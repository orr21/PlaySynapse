"""Gradio theme carrying the shared PlaySynapse design tokens (dark, borders over shadows)."""

import gradio as gr

BG = "#0A0D12"
SURFACE = "#11161F"
SURFACE_2 = "#171E2A"
BORDER = "#232C3B"
TEXT = "#E6EDF5"
MUTED = "#8B97A8"
ACCENT = "#F5B700"


def build_theme() -> gr.themes.Base:
    """
    Dark Base-derived theme. The app is always dark, so light and dark variables
    are set to the same values (otherwise a light OS preference would break contrast).
    """
    both = {
        "body_background_fill": BG,
        "background_fill_primary": BG,
        "background_fill_secondary": SURFACE,
        "body_text_color": TEXT,
        "body_text_color_subdued": MUTED,
        "block_background_fill": SURFACE,
        "block_border_color": BORDER,
        "block_label_background_fill": SURFACE,
        "block_label_text_color": MUTED,
        "block_title_text_color": MUTED,
        "block_info_text_color": MUTED,
        "border_color_primary": BORDER,
        "border_color_accent": ACCENT,
        "panel_background_fill": SURFACE,
        "panel_border_color": BORDER,
        "input_background_fill": SURFACE_2,
        "input_background_fill_focus": SURFACE_2,
        "input_background_fill_hover": SURFACE_2,
        "input_border_color": BORDER,
        "input_border_color_focus": ACCENT,
        "input_border_color_hover": "#2E3A4E",
        "input_placeholder_color": MUTED,
        "button_secondary_background_fill": SURFACE_2,
        "button_secondary_background_fill_hover": "#1E2735",
        "button_secondary_border_color": BORDER,
        "button_secondary_border_color_hover": "#2E3A4E",
        "button_secondary_text_color": TEXT,
        "button_secondary_text_color_hover": TEXT,
        "button_primary_background_fill": ACCENT,
        "button_primary_background_fill_hover": "#FFC81F",
        "button_primary_border_color": ACCENT,
        "button_primary_text_color": "#0A0D12",
        "checkbox_label_background_fill": SURFACE_2,
        "checkbox_label_background_fill_hover": "#1E2735",
        "checkbox_label_background_fill_selected": "rgba(245, 183, 0, 0.14)",
        "checkbox_label_border_color": BORDER,
        "checkbox_label_border_color_hover": "#2E3A4E",
        "checkbox_label_border_color_selected": ACCENT,
        "checkbox_label_text_color": MUTED,
        "checkbox_label_text_color_selected": TEXT,
        "checkbox_background_color_selected": ACCENT,
        "checkbox_border_color_selected": ACCENT,
        "loader_color": ACCENT,
    }
    overrides = {}
    for name, value in both.items():
        overrides[name] = value
        overrides[f"{name}_dark"] = value

    theme = gr.themes.Base(
        primary_hue=gr.themes.colors.amber,
        neutral_hue=gr.themes.colors.slate,
        radius_size=gr.themes.sizes.radius_lg,
        spacing_size=gr.themes.sizes.spacing_md,
        font=[
            gr.themes.GoogleFont("Inter"),
            "ui-sans-serif",
            "system-ui",
            "sans-serif",
        ],
        font_mono=[
            gr.themes.GoogleFont("JetBrains Mono"),
            "ui-monospace",
            "Menlo",
            "monospace",
        ],
    )
    # Not every light/dark pair exists on every variable; set() rejects unknown names,
    # so apply only the ones this Gradio version defines.
    valid = {k: v for k, v in overrides.items() if hasattr(theme, k)}
    return theme.set(
        **valid,
        block_border_width="1px",
        block_shadow="none",
        block_shadow_dark="none",
        button_secondary_shadow="none",
        button_secondary_shadow_dark="none",
        button_primary_shadow="none",
        button_primary_shadow_dark="none",
        shadow_drop="none",
        shadow_drop_lg="none",
        layout_gap="8px",
        button_small_radius="8px",
        button_large_radius="8px",
        block_radius="12px",
    )
