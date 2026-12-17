import React from 'react';

const steps = [
  { label: 'Check API Health', layer: '' },
  { label: 'Fetch OBIS Data', layer: 'Bronze · GCS raw JSON' },
  { label: 'PySpark Transform', layer: 'Silver · Delta Lake on GCS' },
  { label: 'dbt Models', layer: 'Gold · BigQuery views' },
  { label: 'dbt Tests', layer: '' },
  { label: 'STL Anomaly Scoring', layer: '' },
  { label: 'Notify', layer: '' },
];

export default function Pipeline() {
  return (
    <div style={{
      display: 'flex',
      alignItems: 'center',
      gap: '8px',
      overflowX: 'auto',
      padding: '16px 0'
    }}>
      {steps.map((step, i) => (
        <React.Fragment key={i}>
          <div style={{
            background: '#1a1f2e',
            border: '1px solid #00b49c',
            borderRadius: '8px',
            padding: '12px 16px',
            minWidth: '140px',
            textAlign: 'center',
            boxShadow: '0 0 8px rgba(0, 180, 156, 0.2)'
          }}>
            <div style={{ fontWeight: 600, fontSize: '0.9rem' }}>{step.label}</div>
            {step.layer && (
              <div style={{ fontSize: '0.75rem', color: '#00b49c', marginTop: '4px' }}>
                {step.layer}
              </div>
            )}
          </div>
          {i < steps.length - 1 && (
            <div style={{ color: '#00b49c', fontSize: '1.2rem' }}>→</div>
          )}
        </React.Fragment>
      ))}
    </div>
  );
}