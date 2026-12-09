import { ScrollArea as BaseScrollArea } from "@base-ui/react/scroll-area";
import type { ComponentProps, ReactNode, Ref } from "react";
import { cn } from "@/lib/utils";

export interface ScrollAreaProps extends ComponentProps<typeof BaseScrollArea.Root> {
  children: ReactNode;
  viewportClassName?: string;
  viewportRef?: Ref<HTMLDivElement>;
  onViewportScroll?: ComponentProps<"div">["onScroll"];
}

export function ScrollArea({
  className,
  viewportClassName,
  viewportRef,
  onViewportScroll,
  children,
  ...props
}: ScrollAreaProps) {
  return (
    <BaseScrollArea.Root
      data-slot="scroll-area"
      className={cn("relative overflow-hidden", className)}
      {...props}
    >
      <BaseScrollArea.Viewport
        ref={viewportRef}
        onScroll={onViewportScroll}
        className={cn("h-full w-full rounded-[inherit]", viewportClassName)}
      >
        {children}
      </BaseScrollArea.Viewport>
      <BaseScrollArea.Scrollbar
        orientation="vertical"
        className="flex w-2 touch-none p-0.5 transition-opacity select-none"
      >
        <BaseScrollArea.Thumb className="relative flex-1 rounded-full bg-border" />
      </BaseScrollArea.Scrollbar>
    </BaseScrollArea.Root>
  );
}
