"""
Minimal custom CSS for the dashboard.

Colors, fonts, radius and borders come from ``.streamlit/config.toml``; this file
only styles the bits the theme cannot reach (custom HTML cards, tabular numbers).
Surfaces use neutral translucent greys so the same rules work in light and dark.
"""

CSS = """
:root {
  --ps-line: rgba(139, 151, 168, 0.28);
  --ps-fill: rgba(139, 151, 168, 0.08);
  --ps-radius: 12px;
  --ps-accent: #F5B700;
  --ps-mono: "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
}
.ps-num, [data-testid="stMetricValue"] {
  font-family: var(--ps-mono);
  font-variant-numeric: tabular-nums;
  letter-spacing: -0.02em;
}
.ps-muted { opacity: 0.68; font-size: 0.85rem; }
.ps-chip {
  display: inline-block; padding: 0 0.45rem; border: 1px solid var(--ps-line);
  border-radius: 999px; font-size: 0.72rem; font-weight: 600; line-height: 1.5;
  background: var(--ps-fill);
}
.ps-avatar {
  position: relative; display: inline-block; flex: none; width: 56px; height: 42px;
  border-radius: 8px; overflow: hidden; background: var(--ps-fill); border: 1px solid var(--ps-line);
}
.ps-photo {
  position: absolute; inset: 0; background-size: cover; background-position: top center;
}
.ps-initials {
  position: absolute; inset: 0; display: flex; align-items: center; justify-content: center;
  font-size: 0.8rem; font-weight: 600; opacity: 0.6;
}
.ps-avatar-lg { width: 84px; height: 62px; }

/* Player comparison card */
.ps-card {
  border: 1px solid var(--ps-line); border-top: 3px solid var(--accent, var(--ps-accent));
  border-radius: var(--ps-radius); padding: 1rem; background: var(--ps-fill);
}
.ps-card-head { display: flex; align-items: center; gap: 0.75rem; margin-bottom: 0.75rem; }
.ps-card-name { font-weight: 700; font-size: 1.02rem; line-height: 1.2; }
.ps-card-sub { opacity: 0.68; font-size: 0.8rem; margin-top: 2px; }
.ps-card-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 0.5rem; margin-bottom: 0.75rem; }
.ps-stat {
  border: 1px solid var(--ps-line); border-radius: 8px; padding: 0.4rem 0.2rem; text-align: center;
}
.ps-stat-val { display: block; font-size: 1.05rem; font-weight: 600; }
.ps-stat-lbl { display: block; font-size: 0.68rem; opacity: 0.68; letter-spacing: 0.04em; }
.ps-card-splits {
  display: flex; flex-wrap: wrap; gap: 0.25rem 0.9rem; font-size: 0.78rem;
  border-top: 1px solid var(--ps-line); padding-top: 0.6rem;
}
.ps-card-splits b { opacity: 0.68; font-weight: 600; margin-right: 2px; }

/* Leader cards */
.ps-leader-label {
  font-size: 0.72rem; font-weight: 600; letter-spacing: 0.08em; text-transform: uppercase;
  opacity: 0.68; margin-bottom: 0.6rem;
}
.ps-leader-top { display: flex; align-items: center; gap: 0.75rem; flex-wrap: wrap; }
.ps-leader-top-id { flex: 1 1 8rem; min-width: 0; }
.ps-leader-top-name { font-weight: 700; font-size: 1.02rem; overflow-wrap: anywhere; }
.ps-leader-big { text-align: right; }
.ps-leader-big .ps-num { font-size: 1.9rem; font-weight: 600; line-height: 1; }
.ps-unit { font-size: 0.72rem; opacity: 0.68; margin-left: 4px; }
.ps-leader-list { list-style: none; margin: 0.75rem 0 0; padding: 0.5rem 0 0; border-top: 1px solid var(--ps-line); }
.ps-leader-list li { display: flex; align-items: center; gap: 0.5rem; font-size: 0.85rem; padding: 2px 0; }
.ps-rank { width: 1.1rem; opacity: 0.5; font-size: 0.75rem; }
.ps-leader-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.ps-leader-val { font-size: 0.82rem; }

/* Game scoreboard card */
.ps-game { display: flex; flex-direction: column; gap: 0.25rem; }
.ps-side { display: flex; justify-content: space-between; align-items: baseline; opacity: 0.62; }
.ps-side.ps-win { opacity: 1; font-weight: 700; }
.ps-team { font-size: 1.05rem; letter-spacing: 0.02em; }
.ps-score { font-size: 1.5rem; }
.ps-game-foot { margin-top: 0.25rem; }
.ps-game-top { font-size: 0.82rem; border-top: 1px solid var(--ps-line); padding-top: 0.5rem; margin-top: 0.25rem; }

/* Profile + empty state */
.ps-profile-head { display: flex; align-items: center; gap: 1rem; margin-bottom: 0.5rem; }
.ps-profile-name { font-size: 1.5rem; font-weight: 700; line-height: 1.15; }
.ps-empty {
  border: 1px dashed var(--ps-line); border-radius: var(--ps-radius);
  padding: 2rem 1.25rem; text-align: center; background: var(--ps-fill);
}
.ps-empty-icon { font-size: 1.6rem; margin-bottom: 0.25rem; }
.ps-empty-title { font-weight: 600; margin-bottom: 0.25rem; }
"""


def styles_html() -> str:
    """Returns the stylesheet wrapped in a <style> tag."""
    return f"<style>{CSS}</style>"
