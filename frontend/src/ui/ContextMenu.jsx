export default function ContextMenu({ x, y, items, onClose }) {
  if (!items?.length) return null;
  return (
    <div className="ctx-overlay" onClick={onClose} onContextMenu={(e) => { e.preventDefault(); onClose?.(); }}>
      <div
        className="ctx-menu"
        style={{ left: x, top: y }}
        onClick={(e) => e.stopPropagation()}
      >
        {items.map((item, i) => (
          item === "—" ? <hr key={`hr-${i}`} /> : (
            <button
              key={item.label}
              type="button"
              className={item.danger ? "danger" : ""}
              onClick={() => { item.onClick?.(); onClose?.(); }}
            >
              {item.label}
            </button>
          )
        ))}
      </div>
    </div>
  );
}
