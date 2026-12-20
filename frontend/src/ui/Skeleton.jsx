export default function Skeleton({ rows = 6, variant = "chat" }) {
  if (variant === "bubble") {
    return (
      <div className="sk-wrap" aria-hidden="true">
        {Array.from({ length: rows }).map((_, i) => (
          <div key={i} className={`sk-bubble ${i % 2 ? "out" : "in"}`} />
        ))}
      </div>
    );
  }
  return (
    <div className="sk-wrap" aria-hidden="true">
      {Array.from({ length: rows }).map((_, i) => (
        <div className="sk-row" key={i}>
          <i className="sk-avatar" />
          <span>
            <b />
            <b />
          </span>
        </div>
      ))}
    </div>
  );
}
