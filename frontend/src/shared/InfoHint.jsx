import React from "react";

export default function InfoHint({ label, content }) {
  return (
    <button type="button" className="info-icon-btn" aria-label={label}>
      i
      <span className="info-tooltip">{content}</span>
    </button>
  );
}
