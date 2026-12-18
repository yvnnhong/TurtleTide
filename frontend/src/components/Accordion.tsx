import { useState } from "react";

type AccordionProps = {
  title: string;
  children: string;
  defaultOpen?: boolean;
};

export function Accordion({ title, children, defaultOpen = false }: AccordionProps) {
  const [open, setOpen] = useState(defaultOpen);

  return (
    <div className="acc">
      <button type="button" aria-expanded={open} onClick={() => setOpen((current) => !current)}>
        <svg className={open ? "chev open" : "chev"} viewBox="0 0 16 16" aria-hidden="true">
          <path d="M6 3l5 5-5 5" fill="none" stroke="currentColor" strokeWidth="1.6" />
        </svg>
        <span>{title}</span>
      </button>
      <div className={open ? "acc-body open" : "acc-body"}>
        <p>{children}</p>
      </div>
    </div>
  );
}