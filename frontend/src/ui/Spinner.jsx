export default function Spinner({ size = 16 }) {
  return (
    <span className="spinner" role="status" aria-label="Loading" style={{ width: size, height: size }}>
      <svg viewBox="0 0 16 16" width={size} height={size} aria-hidden="true">
        <circle cx="8" cy="8" r="6" fill="none" stroke="currentColor" strokeWidth="2" strokeDasharray="28" strokeLinecap="round" />
      </svg>
    </span>
  );
}
