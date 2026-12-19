#!/usr/bin/env bash
# Sourced only inside smoke.sh's disposable installation. Keep infrastructure
# requests here, outside the installed clients and their evidence directory.

# Only the disposable wrapper owns process control. The serial clients signal
# after confirmed C1 cleanup, then wait for a fresh controller and Git process.
continuity_restarts() {
	local phase
	while IFS= read -r phase <"$token_dir/restart"; do
		case "$phase" in
		forward | reverse) ;;
		*) die "unknown continuity checkpoint" ;;
		esac
		podman restart "$container_server" >/dev/null
		wait_http "$PUBLIC_URL/readyz" 90 --fail --cacert "$tls_dir/ca.crt" || die "controller restart failed"
		podman restart "$container_git" >/dev/null
		wait_http "http://127.0.0.1:${GIT_PORT}/" 30 || die "Git restart failed"
		log "continuity: restarted Control and Git after ${phase} C1"
		touch "$token_dir/$phase.ready"
	done
}

configure_companion() {
	# Both processes use host networking. Never send the provision credential
	# through the workload relay or put it in the installation descriptor.
	local provision_file="${git_credential_dir}/provision"
	if [ ! -s "$provision_file" ]; then
		(umask 077 && openssl rand -hex 32 >"$provision_file")
	fi
	chmod 600 "$provision_file"
	server_common+=(
		"KODEMA_GIT_ADMIN_URL=http://127.0.0.1:${GIT_PORT}"
		"KODEMA_GIT_SERVICE_ID=${SERVICE}"
		"KODEMA_GIT_PROVISION_TOKEN_FILE=${provision_file}"
		"KODEMA_GIT_PUBLIC_URL=${GIT_PUBLIC_URL}"
		"KODEMA_GIT_TRUSTED_ORIGINS=${GIT_PUBLIC_URL},${GIT_WORKLOAD_URL}"
	)
	companion_args+=(--provision-token-file "$provision_file")
}

companion_request() {
	local path=$1 input=$2 expected=$3 status
	status="$(curl -q --silent --show-error --noproxy '*' --max-time 15 \
		--header @"$token_dir/companion-header" --data-binary "$input" \
		--output "$token_dir/observation" --write-out '%{http_code}' \
		"http://127.0.0.1:${GIT_PORT}/_kodema/${path}")"
	[ "$status" = "$expected" ] || die "companion ${path}: HTTP ${status}, expected ${expected}"
}

continuity_probe() {
	local bare="${git_storage}/${TENANT}/${repository}" project="/api/v1/projects/${PROJECT}"
	local base moved tree scope query out="$token_dir/result" yaml request id deadline state
	local provision="${git_credential_dir}/provision"
	[ "$(stat -c %a "$provision")" = 600 ] || die "unsafe provision credential"
	if grep -Fqf "$provision" "$installation_file" || grep -rFqf "$provision" "$Q01_EVIDENCE_DIR"; then
		die "provision credential exposed"
	fi
	# Two independent roots: after moving main, the first is reachable only
	# by the authenticated observation's hidden retention ref.
	local -x GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
	local -x GIT_AUTHOR_DATE=2000-01-01T00:00:00Z GIT_COMMITTER_DATE=2000-01-01T00:00:00Z
	tree="$(git -C "$bare" mktree </dev/null)"
	base="$(git -C "$bare" -c user.name=fixture -c user.email=fixture@localhost commit-tree "$tree" -m base)"
	moved="$(git -C "$bare" -c user.name=fixture -c user.email=fixture@localhost commit-tree "$tree" -m moved)"
	git -C "$bare" update-ref refs/heads/main "$base"
	scope="$(jq -cn --arg tenant "$TENANT" --arg project "$PROJECT" --arg service "$SERVICE" \
		--arg resource "$resource" --arg repo "$repository" --arg guard "$(openssl rand -hex 16)" \
		'{tenant_id:$tenant,project_id:$project,service_id:$service,binding_id:$resource,
		  resource_id:$resource,repository:$repo,repository_binding_version:1,guard_id:$guard}')"
	query="$(jq -c --arg id "$(principal_id "$OIDC_ISSUER" engineer)" \
		'. + {actor:{kind:"human",id:$id},roles:["engineer"],ref:"refs/heads/work/t1",target_ref:"refs/heads/main"}' <<<"$scope")"
	cp "$token_dir/admin-header" "$token_dir/companion-header"
	companion_request ref-head "$query" 401
	printf 'Authorization: Bearer %s\nContent-Type: application/json\n' "$(cat "$provision")" >"$token_dir/companion-header"
	companion_request ref-head "$(jq -c '.repository_binding_version=2' <<<"$query")" 403
	companion_request ref-head "$(jq -c '.project_id="other"' <<<"$query")" 503
	companion_request ref-head "$(jq -c --arg base "$base" --arg missing "$(openssl rand -hex 20)" \
		'.base_commit=$base | .checkout_commit=$missing' <<<"$query")" 503
	companion_request ref-head "$query" 200
	jq -e --arg base "$base" --argjson query "$query" \
		'contains($query) and .target_commit==$base and .retained==true and .found==false and (has("commit")|not)' \
		"$token_dir/observation" >/dev/null || die "expected retained target and absent work ref"
	companion_request keep-refs "$(jq -c '.operation="finish"' <<<"$scope")" 200
	git -C "$bare" update-ref refs/heads/main "$moved" "$base"
	git -C "$bare" reflog expire --expire=now --all
	git -C "$bare" gc --prune=now --quiet
	(
		export GIT_TERMINAL_PROMPT=0 GIT_ASKPASS="$token_dir/askpass.sh" KODEMA_GIT_TOKEN_FILE="$token_dir/bob-token"
		git init -q "$token_dir/cold"
		cd "$token_dir/cold"
		git -c credential.helper= -c http.followRedirects=false -c http.sslCAInfo="$tls_dir/ca.crt" \
			fetch -q --no-tags "$GIT_PUBLIC_URL/$repository" "$base"
		git checkout -q --detach FETCH_HEAD
		[ "$(git rev-parse HEAD)" = "$base" ]
	)

	# Public installed API: a project Admin sets a real bound producer.
	yaml="$(base64 -w0 "$repo_root/docs/specs/fixtures/thread-continuity/container.yaml")"
	api_call PUT "$project/pipelines/continuity" "$(jq -cn --arg yaml "$yaml" '{name:"continuity",yaml:$yaml}')" \
		continuity-apply "$out" || die "apply: $(api_code "$out")"
	request="$(jq -c --arg resource "$resource" '{coding_defaults:{default_coding_pipeline_id:.body.pipeline_id,
		default_repository_resource_id:$resource,default_target_ref:"refs/heads/main"}}' "$out")"
	expect_status engineer PUT "$project/coding-defaults" "$request" 403
	api_call PUT "$project/coding-defaults" "$request" continuity-set "$out" 1 || die "defaults: $(api_code "$out")"
	jq -e --argjson req "$request" '.body.coding_defaults==$req.coding_defaults' "$out" >/dev/null

	# Real admission must see the new, unreported target. Run with only the
	# mounted execution credential and verify a clean workspace.
	yaml="$(base64 -w0 <<EOF
inputs: [repository, {key: expected_base, default: auto}]
actions:
  - name: restore
    image: ${WORKLOAD_IMAGE}
    commands:
      - |
        test ! -e .git
        test -z "\${KODEMA_GIT_PROVISION_TOKEN_FILE:-}"
        git init -q .
        git fetch --no-tags "\$KODEMA_GIT_URL/$repository" "\$(cat /kodema/inputs/expected_base)"
        git checkout --detach FETCH_HEAD
        test "\$(git rev-parse HEAD)" = "$moved"
EOF
	)"
	request="$(jq -cn --arg yaml "$yaml" --arg resource "$resource" '{yaml:$yaml,inputs:{repository:$resource}}')"
	api_call POST "$project/executions" "$request" continuity-live "$out" || die "live admission: $(api_code "$out")"
	id="$(jq -er .body.execution_id "$out")"
	deadline=$((SECONDS + 90))
	while [ "$SECONDS" -lt "$deadline" ]; do
		[ "$(request_status "$token_dir/bob-token" GET "/api/v1/executions/$id" '{}' "$out")" = 200 ] || die "Bob cannot inspect execution"
		jq -e --arg sha "$moved" '.body.inputs.expected_base==$sha' "$out" >/dev/null || die "stale admission"
		state="$(jq -r .body.state "$out")"
		case "$state" in
		succeeded) break ;;
		running | queued) sleep 1 ;;
		*) die "container restore: $state" ;;
		esac
	done
	[ "$state" = succeeded ] || die "container restore timed out"
	podman stop "$container_git" >/dev/null
	if api_call POST "$project/executions" "$request" continuity-offline "$out" ||
		[ "$(api_code "$out")" != dependency_unavailable ]; then
		die "offline admission: expected dependency_unavailable, got $(api_code "$out")"
	fi
	podman start "$container_git" >/dev/null
	wait_http "http://127.0.0.1:${GIT_PORT}/" 30 || die "companion restart failed"
	# Return the default target to the known base for subsequent scenarios.
	git -C "$bare" update-ref refs/heads/main "$base" "$moved"
	companion_request ref-head "$(jq -cn --arg repo "$repository" --arg id "$resource" \
		'{repository:$repo,resource_id:$id,ref:"refs/heads/main"}')" 200
	jq -e --arg base "$base" '.commit==$base' "$token_dir/observation" >/dev/null
	log "continuity: authenticated retention, cold checkout, defaults, live admission and outage verified"
}
