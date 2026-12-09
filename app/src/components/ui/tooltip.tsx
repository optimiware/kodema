import { Tooltip as BaseTooltip } from "@base-ui/react/tooltip";
import type { ComponentProps, ReactNode } from "react";
import { cn } from "@/lib/utils";

export const TooltipProvider = BaseTooltip.Provider;
export const Tooltip = BaseTooltip.Root;
export const TooltipTrigger = BaseTooltip.Trigger;

export interface TooltipContentProps
  extends Omit<ComponentProps<typeof BaseTooltip.Popup>, "children"> {
  children: ReactNode;
  side?: ComponentProps<typeof BaseTooltip.Positioner>["side"];
  sideOffset?: number;
}

export function TooltipContent({
  className,
  children,
  side = "top",
  sideOffset = 6,
  ...props
}: TooltipContentProps) {
  return (
    <BaseTooltip.Portal>
      <BaseTooltip.Positioner
        side={side}
        sideOffset={sideOffset}
        className="z-50 outline-none"
      >
        <BaseTooltip.Popup
          data-slot="tooltip-content"
          className={cn(
            "rounded-md border border-border bg-popover px-2.5 py-1 text-xs text-popover-foreground shadow-md transition-opacity data-[ending-style]:opacity-0 data-[starting-style]:opacity-0",
            className,
          )}
          {...props}
        >
          {children}
        </BaseTooltip.Popup>
      </BaseTooltip.Positioner>
    </BaseTooltip.Portal>
  );
}
