import React from "react";
import { workspaces } from "./selection.js";

export default function WorkspaceNav({ mode, workspace, onChange }) {
  return (
    <nav className="engineering-tabbar workspace-nav" aria-label={mode === "casual" ? "Casual workspaces" : "Nerd workspaces"}>
      {workspaces[mode].map(([id, label]) => (
        <button
          key={id}
          type="button"
          className={workspace === id ? "active" : ""}
          aria-pressed={workspace === id}
          onClick={() => onChange(id)}
        >
          {label}
        </button>
      ))}
    </nav>
  );
}
