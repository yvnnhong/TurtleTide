import React, { useState } from 'react';

export default function Accordion({ title, children, defaultOpen = false }) {
  const [open, setOpen] = useState(defaultOpen);

  return (
    <div style={{ marginBottom: '8px' }}>
      <div
        onClick={() => setOpen(!open)}
        style={{
          display: 'flex',
          alignItems: 'center',
          gap: '10px',
          cursor: 'pointer',
          padding: '10px 0',
          userSelect: 'none'
        }}
      >
        <span style={{
          display: 'inline-block',
          width: '8px',
          height: '8px',
          borderRight: '2px solid #00b49c',
          borderBottom: '2px solid #00b49c',
          transform: open ? 'rotate(45deg)' : 'rotate(-45deg)',
          transition: 'transform 0.25s ease',
          marginTop: open ? '0' : '-2px'
        }} />
        <h3 style={{ margin: 0, fontSize: '1.05rem' }}>{title}</h3>
      </div>
      <div style={{
        maxHeight: open ? '600px' : '0',
        overflow: 'hidden',
        transition: 'max-height 0.35s ease, opacity 0.35s ease',
        opacity: open ? 1 : 0
      }}>
        <div style={{ padding: '0 0 12px 24px', color: '#aaa', lineHeight: '1.6', fontSize: '0.95rem' }}>
          {children}
        </div>
      </div>
    </div>
  );
}