import { useState } from "react";
import { ChevronRight } from "lucide-react";

type AccordionProps = {
  title: string;
  children: string;
  defaultOpen?: boolean;
};

export function Accordion({ title, children, defaultOpen = false }: AccordionProps) {
  const [open, setOpen] = useState(defaultOpen);

  return (
    <div className="border-b border-line">
      <button
        type="button"
        className="flex w-full items-center gap-2 py-3 text-left"
        aria-expanded={open}
        onClick={() => setOpen((current) => !current)}
      >
        <ChevronRight
          className={`size-4 shrink-0 text-accent transition-transform duration-200 ${open ? "rotate-90" : ""}`}
          aria-hidden="true"
        />
        <span className="font-sans text-sm font-semibold tracking-wide text-fg">{title}</span>
      </button>
      <div
        className={`grid transition-[grid-template-rows,opacity] duration-300 ease-out ${
          open ? "grid-rows-[1fr] opacity-100" : "grid-rows-[0fr] opacity-0"
        }`}
      >
        <div className="overflow-hidden">
          <p className="pb-3 pl-6 font-mono text-xs leading-relaxed text-muted">{children}</p>
        </div>
      </div>
    </div>
  );
}
