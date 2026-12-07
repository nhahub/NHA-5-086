#!/usr/bin/python3
"""Native GNOME control center for the existing DataForge Compose stack."""

from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import subprocess
import threading

import gi

gi.require_version("Gtk", "4.0")
gi.require_version("Adw", "1")
try:
    gi.require_version("WebKit", "6.0")
    from gi.repository import WebKit
except (ValueError, ImportError):
    WebKit = None
from gi.repository import Adw, Gdk, GdkPixbuf, GLib, Gtk, Pango  # noqa: E402


PROJECT_ROOT = Path(__file__).resolve().parents[1]
START_SCRIPT = PROJECT_ROOT / "scripts" / "dataforge-start.sh"
STOP_SCRIPT = PROJECT_ROOT / "scripts" / "dataforge-stop.sh"
STATUS_SCRIPT = START_SCRIPT
LOG_LIMIT = 14_000
DEFAULT_WINDOW_SIZE = (1240, 860)

CSS = b"""
window, .df-root { background: #080e18; color: #e9f2fc; }
.df-sidebar {
  min-width: 160px; padding: 15px 10px 12px;
  background: linear-gradient(180deg, #0d1726 0%, #0a111d 100%);
  border-right: 1px solid rgba(120, 160, 205, .14);
}
.df-brand-row { padding: 2px 2px 10px; }
.df-brand-name { color: #f3f8ff; font-size: 15px; font-weight: 750; letter-spacing: .2px; }
.df-brand-subtitle { color: #8195ad; font-size: 9px; }
.df-nav-heading { color: #61748c; font-size: 8px; font-weight: 700; letter-spacing: 1.5px; padding: 9px 8px 5px; }
.df-nav {
  min-height: 36px; padding: 0 8px; margin: 1px 0; border-radius: 9px;
  color: #93a6bc; background: transparent; border: 1px solid transparent;
  transition: background 160ms ease, color 160ms ease, border-color 160ms ease;
}
.df-nav:hover { color: #e4f3ff; background: rgba(43, 83, 125, .22); }
.df-nav.active { color: #76d8ff; background: linear-gradient(100deg, rgba(27, 125, 185, .24), rgba(29, 71, 116, .13)); border-color: rgba(86, 177, 235, .18); }
.df-nav:disabled { opacity: .42; }
.df-sidebar-spacer { min-height: 12px; }
.df-sidebar-art { padding: 9px; border-radius: 13px; border: 1px solid rgba(100, 149, 198, .13); background: radial-gradient(circle at 50% 30%, rgba(38, 106, 160, .2), rgba(17, 30, 47, .42)); }
.df-sidebar-art-title { color: #9fb8d0; font-size: 9px; font-weight: 650; }
.df-sidebar-art-copy { color: #7188a2; font-size: 8px; }
.df-sidebar-footer { color: #61758d; font-size: 8px; letter-spacing: .55px; padding: 10px 2px 0; }
.df-main { background: radial-gradient(ellipse at 72% 0%, rgba(17, 43, 72, .25), transparent 42%), #080e18; }
.df-header { background: rgba(9, 16, 27, .92); border-bottom: 1px solid rgba(120, 160, 205, .12); padding: 0 13px; }
.df-header-title { color: #dce8f5; font-size: 12px; font-weight: 700; letter-spacing: 1.4px; }
.df-header-kicker { color: #6e829a; font-size: 10px; }
.df-page-scroll { background: transparent; }
.df-content { padding: 14px 16px 10px; }
.df-hero {
  min-height: 178px; padding: 17px 16px;
  border-radius: 22px; border: 1px solid rgba(92, 156, 213, .23);
  background: linear-gradient(112deg, rgba(15, 36, 61, .98), rgba(13, 29, 49, .96) 54%, rgba(11, 28, 48, .9));
  box-shadow: 0 18px 48px rgba(0, 0, 0, .22);
  animation: df-hero-glow 13s ease-in-out infinite alternate;
}
.df-hero-copy { padding: 4px 0; }
.df-hero-layout > flowboxchild { padding: 0; background: transparent; }
.df-hero-logo { margin: 2px 0 1px; }
.df-hero-eyebrow { color: #71c8f4; font-size: 9px; font-weight: 750; letter-spacing: 2.1px; }
.df-hero-subtitle { color: #9bb3cb; font-size: 13px; }
.df-hero-tagline { color: #e5f3ff; font-size: 17px; font-weight: 550; padding-top: 8px; }
.df-hero-visual { min-width: 0; }
.df-section-heading { color: #e5effa; font-size: 13px; font-weight: 700; }
.df-section-caption { color: #71859d; font-size: 10px; }
.df-status-card {
  padding: 14px 18px; border-radius: 16px;
  border: 1px solid rgba(120, 160, 205, .16);
  background: linear-gradient(105deg, rgba(18, 31, 47, .92), rgba(14, 25, 39, .92));
}
.df-status-dot { font-size: 19px; }
.df-dot-running { color: #43d7a3; }
.df-dot-stopped { color: #8a99aa; }
.df-dot-starting { color: #45c9ff; animation: df-pulse 1.35s ease-in-out infinite; }
.df-dot-stopping { color: #f4a25f; animation: df-pulse 1.2s ease-in-out infinite; }
.df-dot-error { color: #f16f7f; }
.df-dot-checking { color: #59b9eb; animation: df-pulse 1.5s ease-in-out infinite; }
.df-status-eyebrow { color: #788da5; font-size: 9px; font-weight: 750; letter-spacing: 1.5px; }
.df-status-value { color: #f0f6fd; font-size: 17px; font-weight: 720; }
.df-status-detail { color: #8ba0b8; font-size: 10px; }
.df-status-count { color: #aac1d8; font-size: 10px; font-weight: 650; padding: 7px 10px; border-radius: 9px; background: rgba(42, 68, 94, .32); }
.df-error {
  padding: 10px 13px; border-radius: 10px; color: #ffd8dc;
  background: rgba(126, 34, 51, .38); border: 1px solid rgba(239, 111, 131, .3);
}
.df-progress trough { background: rgba(67, 121, 164, .17); border-radius: 5px; min-height: 4px; }
.df-progress progress { background: #35b9ee; border-radius: 5px; }
.df-controls-grid { margin-top: 1px; }
.df-action {
  min-height: 118px; padding: 13px 14px; border-radius: 16px;
  background: linear-gradient(145deg, rgba(18, 31, 47, .97), rgba(13, 24, 37, .97));
  border: 1px solid rgba(115, 151, 187, .18); color: #edf5fc;
  box-shadow: 0 8px 22px rgba(0, 0, 0, .12);
  transition: background 150ms ease, border-color 150ms ease, box-shadow 150ms ease;
}
.df-action:hover { background: linear-gradient(145deg, rgba(27, 48, 70, .98), rgba(17, 34, 53, .98)); border-color: rgba(112, 184, 237, .42); box-shadow: 0 12px 26px rgba(0, 0, 0, .2); }
.df-action:disabled { opacity: .42; box-shadow: none; }
.df-action-start { border-top: 2px solid rgba(64, 216, 163, .7); }
.df-action-dashboard { border-top: 2px solid rgba(67, 183, 247, .8); }
.df-action-stop { border-top: 2px solid rgba(239, 107, 124, .7); }
.df-action-start .df-action-icon { color: #48d8a2; }
.df-action-dashboard .df-action-icon { color: #55c8ff; }
.df-action-stop .df-action-icon { color: #f0808e; }
.df-action-title { color: #edf5fc; font-size: 13px; font-weight: 720; }
.df-action-copy { color: #8398af; font-size: 9px; }
.df-activity {
  padding: 15px 17px 12px; border-radius: 16px;
  border: 1px solid rgba(120, 160, 205, .14);
  background: rgba(12, 21, 33, .86);
}
.df-log { color: #a9bacb; background: transparent; font-family: monospace; font-size: 10px; }
.df-log-scroll { border-radius: 8px; background: rgba(7, 13, 21, .5); }
.df-clear-log { color: #7890a9; font-size: 9px; }
.df-page-title { color: #eaf3fc; font-size: 25px; font-weight: 750; }
.df-about-card { padding: 22px; border-radius: 18px; border: 1px solid rgba(120, 160, 205, .15); background: rgba(16, 29, 45, .86); }
.df-dashboard-toolbar { padding: 11px 18px; border-bottom: 1px solid rgba(120, 160, 205, .12); }
.df-webview { background: #0b111b; }
.df-loading { color: #b7c5d5; padding: 16px; }
.df-footer { color: #52677f; font-size: 9px; padding-top: 2px; }
@keyframes df-pulse { 0% { opacity: .5; } 50% { opacity: 1; } 100% { opacity: .5; } }
@keyframes df-hero-glow { 0% { background-position: 0% 50%; } 100% { background-position: 100% 50%; } }
"""


class DataForgeControlCenter(Adw.Application):
    def __init__(self) -> None:
        super().__init__(application_id="org.depi.dataforge")
        self.window: Adw.ApplicationWindow | None = None
        self.status_name = "Checking"
        self.dashboard_running = False
        self.compose_containers = 0
        self.busy = False
        self.status_pending = False
        self.action_error: str | None = None
        self.last_verified_state: str | None = None
        self._style_installed = False

    def do_activate(self) -> None:
        if self.window is not None:
            self.window.present()
            return

        Adw.StyleManager.get_default().set_color_scheme(Adw.ColorScheme.FORCE_DARK)
        self._install_css()
        self.window = Adw.ApplicationWindow(application=self, title="DataForge")
        self.window.set_default_size(*DEFAULT_WINDOW_SIZE)
        self.window.set_size_request(800, 560)
        self.window.connect("close-request", self._on_close_request)

        root = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=0)
        root.set_hexpand(True)
        root.set_homogeneous(False)
        self.root = root
        root.add_css_class("df-root")
        self._build_sidebar(root)

        self.main = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=0)
        self.main.add_css_class("df-main")
        self.main.set_hexpand(True)
        self.main.set_vexpand(True)
        self._build_header()
        root.append(self.main)
        self.window.set_content(root)

        self._build_pages()
        self._build_activity_log()
        self._build_home()
        self._build_dashboard_page()
        self._build_about_page()
        self._update_buttons()
        self.window.present()
        self._append_log("Control Center opened; requesting current Compose status.", "INFO")
        self._refresh_status()
        GLib.timeout_add_seconds(4, self._schedule_status_refresh)

    def _install_css(self) -> None:
        if self._style_installed:
            return
        provider = Gtk.CssProvider()
        provider.load_from_data(CSS)
        display = Gdk.Display.get_default()
        if display is not None:
            Gtk.StyleContext.add_provider_for_display(
                display, provider, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION
            )
        self._style_installed = True

    def _build_sidebar(self, parent: Gtk.Box) -> None:
        sidebar = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=0)
        self.sidebar = sidebar
        sidebar.set_hexpand(False)
        sidebar.set_halign(Gtk.Align.START)
        sidebar.set_size_request(160, -1)
        sidebar.set_vexpand(True)
        sidebar.add_css_class("df-sidebar")

        brand = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=7)
        brand.add_css_class("df-brand-row")
        logo_path = PROJECT_ROOT / "assets" / "logo_icon.png"
        logo = Gtk.Image.new_from_file(str(logo_path))
        logo.set_pixel_size(28)
        logo.set_valign(Gtk.Align.CENTER)
        brand.append(logo)
        brand_text = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=3)
        name = Gtk.Label(label="DataForge")
        name.add_css_class("df-brand-name")
        name.set_halign(Gtk.Align.START)
        brand_text.append(name)
        subtitle = Gtk.Label(label="Data Engineering Platform")
        subtitle.add_css_class("df-brand-subtitle")
        subtitle.set_halign(Gtk.Align.START)
        subtitle.set_max_width_chars(15)
        subtitle.set_ellipsize(Pango.EllipsizeMode.END)
        brand_text.append(subtitle)
        brand.append(brand_text)
        sidebar.append(brand)

        nav_heading = Gtk.Label(label="WORKSPACE")
        nav_heading.add_css_class("df-nav-heading")
        nav_heading.set_halign(Gtk.Align.START)
        sidebar.append(nav_heading)
        self.nav_buttons: dict[str, Gtk.Button] = {}
        self.nav_buttons["home"] = self._nav_button("Home", "go-home-symbolic", self._show_home)
        self.nav_buttons["dashboard"] = self._nav_button("Dashboard", "view-grid-symbolic", self._open_dashboard)
        self.nav_buttons["about"] = self._nav_button("About", "help-about-symbolic", self._show_about)
        for button in self.nav_buttons.values():
            sidebar.append(button)
        self.nav_buttons["home"].add_css_class("active")

        spacer = Gtk.Box()
        spacer.set_vexpand(True)
        spacer.add_css_class("df-sidebar-spacer")
        sidebar.append(spacer)

        art = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=8)
        art.set_halign(Gtk.Align.FILL)
        art.add_css_class("df-sidebar-art")
        art_heading = Gtk.Label(label="DATA PIPELINE")
        art_heading.add_css_class("df-sidebar-art-title")
        art_heading.set_halign(Gtk.Align.START)
        art.append(art_heading)
        art_icon = Gtk.Image.new_from_icon_name("drive-harddisk-symbolic")
        art_icon.set_pixel_size(31)
        art_icon.set_halign(Gtk.Align.CENTER)
        art_icon.add_css_class("df-action-icon")
        art.append(art_icon)
        art_copy = Gtk.Label(label="INGEST  ·  MODEL  ·  REPORT")
        art_copy.add_css_class("df-sidebar-art-copy")
        art_copy.set_halign(Gtk.Align.CENTER)
        art_copy.set_max_width_chars(20)
        art.append(art_copy)
        sidebar.append(art)

        footer = Gtk.Label(label="BUILD  ·  TRANSFORM  ·  ANALYZE")
        footer.add_css_class("df-sidebar-footer")
        footer.set_halign(Gtk.Align.CENTER)
        sidebar.append(footer)
        parent.append(sidebar)

    def _nav_button(self, label: str, icon_name: str, callback) -> Gtk.Button:
        button = Gtk.Button()
        button.add_css_class("df-nav")
        row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        row.set_halign(Gtk.Align.START)
        icon = Gtk.Image.new_from_icon_name(icon_name)
        icon.set_pixel_size(15)
        row.append(icon)
        text = Gtk.Label(label=label)
        text.set_halign(Gtk.Align.START)
        row.append(text)
        button.set_child(row)
        button.connect("clicked", callback)
        return button

    def _build_header(self) -> None:
        header = Adw.HeaderBar()
        header.add_css_class("df-header")
        title_box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=2)
        self.header_title = Gtk.Label(label="HOME")
        self.header_title.add_css_class("df-header-title")
        self.header_subtitle = Gtk.Label(label="DataForge Desktop Control Center")
        self.header_subtitle.add_css_class("df-header-kicker")
        title_box.append(self.header_title)
        title_box.append(self.header_subtitle)
        header.set_title_widget(title_box)
        self.main.append(header)

    def _build_pages(self) -> None:
        self.page_stack = Gtk.Stack()
        self.page_stack.set_vexpand(True)
        self.page_stack.set_transition_type(Gtk.StackTransitionType.CROSSFADE)
        self.page_stack.set_transition_duration(220)
        self.main.append(self.page_stack)

        self.home_page = Gtk.ScrolledWindow()
        self.home_page.set_policy(Gtk.PolicyType.NEVER, Gtk.PolicyType.AUTOMATIC)
        self.home_page.set_vexpand(True)
        self.home_page.add_css_class("df-page-scroll")
        self.page_stack.add_named(self.home_page, "home")
        self._build_status_controls()

    def _build_home(self) -> None:
        content = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=17)
        content.set_margin_start(16)
        content.set_margin_end(16)
        content.set_margin_top(16)
        content.set_margin_bottom(12)
        content.set_vexpand(True)
        content.set_valign(Gtk.Align.FILL)
        content.add_css_class("df-content")
        self.home_content = content
        self.home_page.set_child(content)
        self._build_hero(content)
        self._build_status_card(content)
        self._build_action_cards(content)
        content.append(self.activity_panel)
        footer = Gtk.Label(label="Existing Compose project  ·  Persistent volumes protected")
        footer.add_css_class("df-footer")
        footer.set_halign(Gtk.Align.CENTER)
        content.append(footer)

    def _build_hero(self, parent: Gtk.Box) -> None:
        hero = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=0)
        self.hero = hero
        hero.set_hexpand(True)
        hero.add_css_class("df-hero")
        layout = Gtk.FlowBox()
        layout.set_selection_mode(Gtk.SelectionMode.NONE)
        layout.set_homogeneous(False)
        layout.set_min_children_per_line(1)
        layout.set_max_children_per_line(2)
        layout.set_column_spacing(10)
        layout.set_row_spacing(0)
        layout.set_hexpand(True)
        layout.add_css_class("df-hero-layout")
        self.hero_layout = layout
        hero.append(layout)
        copy = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=7)
        self.hero_copy = copy
        copy.set_hexpand(True)
        copy.set_valign(Gtk.Align.CENTER)
        copy.add_css_class("df-hero-copy")
        eyebrow = Gtk.Label(label="YOUR DATA PLATFORM")
        eyebrow.add_css_class("df-hero-eyebrow")
        eyebrow.set_halign(Gtk.Align.START)
        copy.append(eyebrow)
        logo = self._scaled_logo(
            PROJECT_ROOT / "assets" / "logo_monochrome_white.png", max_width=270, max_height=59
        )
        self.hero_logo = logo
        logo.add_css_class("df-hero-logo")
        logo_row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=0)
        logo_row.set_halign(Gtk.Align.START)
        logo_row.set_hexpand(False)
        logo_row.set_size_request(270, 59)
        self.hero_logo_row = logo_row
        logo_row.append(logo)
        copy.append(logo_row)
        subtitle = Gtk.Label(label="Data Engineering Platform")
        subtitle.add_css_class("df-hero-subtitle")
        subtitle.set_halign(Gtk.Align.START)
        copy.append(subtitle)
        tagline = Gtk.Label(label="Your data. Your insights.")
        tagline.add_css_class("df-hero-tagline")
        tagline.set_halign(Gtk.Align.START)
        copy.append(tagline)
        layout.insert(copy, -1)

        self.hero_visual = Gtk.DrawingArea()
        self.hero_visual.set_content_width(200)
        self.hero_visual.set_content_height(150)
        self.hero_visual.set_hexpand(True)
        self.hero_visual.set_valign(Gtk.Align.CENTER)
        self.hero_visual.set_draw_func(self._draw_hero_visual)
        self.hero_visual.add_css_class("df-hero-visual")
        layout.insert(self.hero_visual, -1)
        parent.append(hero)

    @staticmethod
    def _scaled_logo(path: Path, max_width: int, max_height: int) -> Gtk.Picture:
        source = GdkPixbuf.Pixbuf.new_from_file(str(path))
        scale = min(max_width / source.get_width(), max_height / source.get_height())
        width = max(1, round(source.get_width() * scale))
        height = max(1, round(source.get_height() * scale))
        scaled = source.scale_simple(width, height, GdkPixbuf.InterpType.BILINEAR)
        texture = Gdk.Texture.new_for_pixbuf(scaled)
        picture = Gtk.Picture.new_for_paintable(texture)
        picture.set_can_shrink(True)
        picture.set_content_fit(Gtk.ContentFit.CONTAIN)
        picture.set_size_request(width, height)
        picture.set_hexpand(False)
        picture.set_halign(Gtk.Align.START)
        return picture

    @staticmethod
    def _draw_hero_visual(_area, cr, width: int, height: int) -> None:
        scale = min(width / 320.0, height / 190.0, 1.0)
        cr.save()
        cr.translate((width - 320 * scale) / 2, (height - 190 * scale) / 2)
        cr.scale(scale, scale)

        for radius, alpha in ((86, .025), (61, .035), (37, .045)):
            cr.set_source_rgba(.16, .65, .94, alpha)
            cr.arc(167, 91, radius, 0, 6.283)
            cr.fill()

        # Fine connection paths between ingestion, storage, and analytics.
        cr.set_line_width(1.2)
        cr.set_source_rgba(0.28, 0.75, 0.98, 0.42)
        for path in ((27, 56, 77, 48, 99, 72), (221, 56, 263, 40, 291, 60),
                     (35, 139, 75, 148, 101, 121), (220, 123, 257, 149, 290, 132)):
            cr.move_to(path[0], path[1])
            cr.curve_to(path[0] + 20, path[1], path[2] - 15, path[3], path[2], path[3])
            cr.line_to(path[4], path[5])
            cr.stroke()

        # Three data nodes with soft rings.
        for x, y, radius in ((40, 56, 5), (281, 56, 4), (43, 139, 4), (283, 132, 5)):
            cr.set_source_rgba(0.25, 0.75, 1, 0.12)
            cr.arc(x, y, radius * 2.3, 0, 6.283)
            cr.fill()
            cr.set_source_rgba(0.46, 0.84, 1, 0.93)
            cr.arc(x, y, radius, 0, 6.283)
            cr.fill()

        # Glowing database cylinder.
        cr.set_source_rgba(0.05, 0.27, 0.46, 0.70)
        cr.move_to(110, 62)
        cr.line_to(110, 128)
        cr.curve_to(110, 144, 224, 144, 224, 128)
        cr.line_to(224, 62)
        cr.curve_to(224, 79, 110, 79, 110, 62)
        cr.fill_preserve()
        cr.set_source_rgba(0.28, 0.76, 0.98, 0.65)
        cr.set_line_width(1.3)
        cr.stroke()
        for y in (84, 106):
            cr.move_to(110, y)
            cr.curve_to(110, y + 15, 224, y + 15, 224, y)
            cr.stroke()

        cr.set_source_rgba(0.07, 0.34, 0.56, 0.94)
        cr.save()
        cr.translate(167, 62)
        cr.scale(57, 12)
        cr.arc(0, 0, 1, 0, 6.283)
        cr.restore()
        cr.fill_preserve()
        cr.set_source_rgba(0.43, 0.85, 1, 0.9)
        cr.set_line_width(1.5)
        cr.stroke()
        cr.set_source_rgba(0.61, 0.91, 1, 0.8)
        cr.set_line_width(1)
        cr.move_to(137, 62)
        cr.curve_to(137, 72, 197, 72, 197, 62)
        cr.stroke()

        # Analytics bars and small flow marks.
        cr.set_source_rgba(0.26, 0.72, 0.95, 0.74)
        for x, bar_h in ((251, 17), (260, 26), (269, 37)):
            cr.rectangle(x, 116 - bar_h, 4, bar_h)
            cr.fill()
        cr.set_source_rgba(0.55, 0.84, 1, 0.78)
        cr.set_line_width(1.6)
        cr.move_to(246, 85)
        cr.line_to(258, 75)
        cr.line_to(270, 80)
        cr.line_to(283, 66)
        cr.stroke()
        cr.restore()

    def _build_status_controls(self) -> None:
        self.status_dot = Gtk.Label(label="●")
        self.status_dot.add_css_class("df-status-dot")
        self.status_label = Gtk.Label(label="Checking…")
        self.status_detail = Gtk.Label(label="Checking Docker and the DataForge Compose project.")
        self.status_count = Gtk.Label(label="Checking containers")
        self.spinner = Gtk.Spinner()
        self.error_box = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=9)
        self.error_box.add_css_class("df-error")
        self.error_label = Gtk.Label()
        self.error_label.set_wrap(True)
        self.error_label.set_xalign(0)
        self.error_box.append(self.error_label)
        self.error_box.set_visible(False)
        self.progress = Gtk.ProgressBar()
        self.progress.set_pulse_step(0.08)
        self.progress.set_visible(False)
        self.progress.add_css_class("df-progress")

    def _build_status_card(self, parent: Gtk.Box) -> None:
        card = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=13)
        self.status_card = card
        card.set_hexpand(True)
        card.add_css_class("df-status-card")
        card.append(self.status_dot)
        labels = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=3)
        labels.set_hexpand(True)
        eyebrow = Gtk.Label(label="DATAFORGE SERVICES")
        eyebrow.add_css_class("df-status-eyebrow")
        eyebrow.set_halign(Gtk.Align.START)
        labels.append(eyebrow)
        self.status_label.add_css_class("df-status-value")
        self.status_label.set_halign(Gtk.Align.START)
        labels.append(self.status_label)
        self.status_detail.add_css_class("df-status-detail")
        self.status_detail.set_halign(Gtk.Align.START)
        self.status_detail.set_wrap(True)
        labels.append(self.status_detail)
        card.append(labels)
        self.status_count.add_css_class("df-status-count")
        card.append(self.status_count)
        card.append(self.spinner)
        parent.append(card)
        parent.append(self.error_box)
        parent.append(self.progress)

    def _action_card(self, title: str, copy: str, icon_name: str,
                     accent: str, callback) -> Gtk.Button:
        button = Gtk.Button()
        button.add_css_class("df-action")
        button.add_css_class(accent)
        inner = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=8)
        inner.set_halign(Gtk.Align.CENTER)
        icon = Gtk.Image.new_from_icon_name(icon_name)
        icon.set_pixel_size(23)
        icon.add_css_class("df-action-icon")
        inner.append(icon)
        heading = Gtk.Label(label=title)
        heading.add_css_class("df-action-title")
        inner.append(heading)
        description = Gtk.Label(label=copy)
        description.add_css_class("df-action-copy")
        description.set_wrap(True)
        description.set_justify(Gtk.Justification.CENTER)
        description.set_max_width_chars(27)
        inner.append(description)
        button.set_child(inner)
        button.connect("clicked", callback)
        return button

    def _build_action_cards(self, parent: Gtk.Box) -> None:
        heading_row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=12)
        heading_stack = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=3)
        heading = Gtk.Label(label="Project controls")
        heading.add_css_class("df-section-heading")
        heading.set_halign(Gtk.Align.START)
        heading_stack.append(heading)
        caption = Gtk.Label(label="Manage the existing DataForge services")
        caption.add_css_class("df-section-caption")
        caption.set_halign(Gtk.Align.START)
        heading_stack.append(caption)
        heading_row.append(heading_stack)
        parent.append(heading_row)

        flow = Gtk.FlowBox()
        flow.set_selection_mode(Gtk.SelectionMode.NONE)
        flow.set_homogeneous(True)
        flow.set_min_children_per_line(1)
        flow.set_max_children_per_line(3)
        flow.set_column_spacing(12)
        flow.set_row_spacing(10)
        flow.add_css_class("df-controls-grid")
        self.controls_flow = flow
        self.start_button = self._action_card(
            "Start Services", "Start the Compose stack and verify health", "media-playback-start-symbolic",
            "df-action-start", self._start_services,
        )
        self.open_button = self._action_card(
            "Open Dashboard", "View Streamlit inside this window", "view-grid-symbolic",
            "df-action-dashboard", self._open_dashboard,
        )
        self.stop_button = self._action_card(
            "Stop Services", "Stop the Compose project; keep all volumes", "media-playback-stop-symbolic",
            "df-action-stop", self._stop_services,
        )
        for button in (self.start_button, self.open_button, self.stop_button):
            flow.insert(button, -1)
        parent.append(flow)

    def _build_activity_log(self) -> None:
        panel = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=9)
        self.activity_panel = panel
        panel.add_css_class("df-activity")
        heading_row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=10)
        heading = Gtk.Label(label="Activity log")
        heading.add_css_class("df-section-heading")
        heading.set_halign(Gtk.Align.START)
        heading.set_hexpand(True)
        heading_row.append(heading)
        clear = Gtk.Button(label="Clear log")
        clear.add_css_class("df-clear-log")
        clear.connect("clicked", self._clear_log)
        heading_row.append(clear)
        panel.append(heading_row)

        self.log_buffer = Gtk.TextBuffer()
        for name, color in (("timestamp", "#60758d"), ("INFO", "#68bce8"),
                            ("SUCCESS", "#46d5a0"), ("WARNING", "#f2b75d"),
                            ("ERROR", "#f07889"), ("message", "#aabbd0")):
            self.log_buffer.create_tag(name, foreground=color)
        self.log_view = Gtk.TextView(buffer=self.log_buffer)
        self.log_view.set_editable(False)
        self.log_view.set_cursor_visible(False)
        self.log_view.set_wrap_mode(Gtk.WrapMode.WORD_CHAR)
        self.log_view.add_css_class("df-log")
        log_scroll = Gtk.ScrolledWindow()
        log_scroll.set_min_content_height(96)
        log_scroll.set_vexpand(True)
        log_scroll.set_child(self.log_view)
        log_scroll.add_css_class("df-log-scroll")
        panel.append(log_scroll)
        panel.set_vexpand(True)

    def _append_log(self, message: str, level: str = "INFO") -> None:
        line = message.strip()
        if not line:
            return
        level = level if level in {"INFO", "SUCCESS", "WARNING", "ERROR"} else "INFO"
        timestamp = datetime.now().astimezone().strftime("%H:%M:%S")
        end = self.log_buffer.get_end_iter()
        self.log_buffer.insert_with_tags_by_name(end, f"{timestamp}  ", "timestamp")
        self.log_buffer.insert_with_tags_by_name(end, f"{level:<7}", level)
        self.log_buffer.insert_with_tags_by_name(end, f"{line}\n", "message")
        end = self.log_buffer.get_end_iter()
        if end.get_offset() > LOG_LIMIT:
            trim = end.get_offset() - LOG_LIMIT
            self.log_buffer.delete(self.log_buffer.get_start_iter(), self.log_buffer.get_iter_at_offset(trim))
        GLib.idle_add(self._scroll_log_to_end)

    def _clear_log(self, *_args) -> None:
        self.log_buffer.set_text("")
        self._append_log("Activity log cleared by user.", "INFO")

    def _scroll_log_to_end(self) -> bool:
        end = self.log_buffer.get_end_iter()
        self.log_view.scroll_to_iter(end, 0.0, False, 0.0, 1.0)
        return GLib.SOURCE_REMOVE

    def _build_dashboard_page(self) -> None:
        page = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=0)
        toolbar = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=12)
        toolbar.add_css_class("df-dashboard-toolbar")
        home = Gtk.Button(label="Home")
        home.set_icon_name("go-previous-symbolic")
        home.add_css_class("df-nav")
        home.connect("clicked", self._show_home)
        toolbar.append(home)
        self.dashboard_loading = Gtk.Spinner()
        toolbar.append(self.dashboard_loading)
        self.dashboard_page_status = Gtk.Label(label="DataForge Dashboard")
        self.dashboard_page_status.add_css_class("df-status-detail")
        self.dashboard_page_status.set_hexpand(True)
        self.dashboard_page_status.set_xalign(0)
        toolbar.append(self.dashboard_page_status)
        page.append(toolbar)
        if WebKit is None:
            message = Gtk.Label(label="Install gir1.2-webkit-6.0 to embed the dashboard.")
            message.add_css_class("df-loading")
            message.set_wrap(True)
            page.append(message)
            self.web_view = None
        else:
            self.web_view = WebKit.WebView()
            self.web_view.add_css_class("df-webview")
            self.web_view.set_hexpand(True)
            self.web_view.set_vexpand(True)
            self.web_view.connect("load-changed", self._dashboard_load_changed)
            self.web_view.connect("load-failed", self._dashboard_load_failed)
            page.append(self.web_view)
        self.page_stack.add_named(page, "dashboard")

    def _build_about_page(self) -> None:
        page = Gtk.ScrolledWindow()
        page.set_policy(Gtk.PolicyType.NEVER, Gtk.PolicyType.AUTOMATIC)
        page.set_vexpand(True)
        box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=18)
        box.set_margin_start(32)
        box.set_margin_end(32)
        box.set_margin_top(30)
        box.set_margin_bottom(30)
        box.add_css_class("df-content")
        title = Gtk.Label(label="About DataForge")
        title.add_css_class("df-page-title")
        title.set_halign(Gtk.Align.START)
        box.append(title)
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=10)
        card.add_css_class("df-about-card")
        description = Gtk.Label(label="Data Engineering Platform")
        description.add_css_class("df-section-heading")
        description.set_halign(Gtk.Align.START)
        card.append(description)
        copy = Gtk.Label(label="DataForge brings the project’s existing Airflow, Kafka, PostgreSQL, dbt, machine-learning, and Streamlit components together through its current Docker Compose stack.")
        copy.add_css_class("df-status-detail")
        copy.set_halign(Gtk.Align.START)
        copy.set_wrap(True)
        card.append(copy)
        root_label = Gtk.Label(label=f"Project directory  ·  {PROJECT_ROOT}")
        root_label.add_css_class("df-status-detail")
        root_label.set_halign(Gtk.Align.START)
        root_label.set_wrap(True)
        card.append(root_label)
        box.append(card)
        page.set_child(box)
        self.page_stack.add_named(page, "about")

    def _set_active_nav(self, name: str) -> None:
        for key, button in self.nav_buttons.items():
            if key == name:
                button.add_css_class("active")
            else:
                button.remove_css_class("active")
        self.header_title.set_text(name.upper())
        self.header_subtitle.set_text({
            "home": "DataForge Desktop Control Center",
            "dashboard": "Streamlit embedded view",
            "about": "Platform information",
        }[name])

    def _show_home(self, *_args) -> None:
        self.page_stack.set_visible_child_name("home")
        self._set_active_nav("home")

    def _show_about(self, *_args) -> None:
        self.page_stack.set_visible_child_name("about")
        self._set_active_nav("about")

    def _show_dashboard(self) -> None:
        if self.web_view is None:
            self._show_error("Install gir1.2-webkit-6.0 to display the dashboard inside this window.")
            return
        self.page_stack.set_visible_child_name("dashboard")
        self._set_active_nav("dashboard")
        self.dashboard_page_status.set_text("Loading DataForge Dashboard…")
        self.dashboard_loading.start()
        self.web_view.load_uri("http://127.0.0.1:8501")

    def _dashboard_load_changed(self, _view, event) -> None:
        if event == WebKit.LoadEvent.FINISHED:
            self.dashboard_loading.stop()
            self.dashboard_page_status.set_text("DataForge Dashboard")
            self._append_log("Streamlit dashboard loaded in the embedded view.", "SUCCESS")

    def _dashboard_load_failed(self, _view, _event, failing_uri, error) -> bool:
        self.dashboard_loading.stop()
        self.dashboard_page_status.set_text("Dashboard failed to load")
        detail = f"Could not load {failing_uri}: {error.message}"
        self._show_error(detail)
        self._append_log(detail, "ERROR")
        return False

    def _set_services_status(self, state: str, detail: str) -> None:
        allowed = {"Running", "Stopped", "Starting", "Stopping", "Error", "Checking"}
        self.status_name = state if state in allowed else "Error"
        self.status_label.set_text("Checking…" if self.status_name == "Checking" else self.status_name)
        self.status_detail.set_text(detail)
        for css_class in ("df-dot-running", "df-dot-stopped", "df-dot-starting",
                          "df-dot-stopping", "df-dot-error", "df-dot-checking"):
            self.status_dot.remove_css_class(css_class)
        css_class = {
            "Running": "df-dot-running", "Stopped": "df-dot-stopped",
            "Starting": "df-dot-starting", "Stopping": "df-dot-stopping",
            "Error": "df-dot-error", "Checking": "df-dot-checking",
        }[self.status_name]
        self.status_dot.add_css_class(css_class)
        self._update_buttons()

    def _update_buttons(self) -> None:
        disabled = self.busy
        self.start_button.set_sensitive(not disabled and self.status_name not in {"Running", "Starting", "Stopping", "Checking"})
        self.open_button.set_sensitive(not disabled and self.status_name == "Running")
        can_stop = self.status_name in {"Running", "Starting"} or self.compose_containers > 0 or self.dashboard_running
        self.stop_button.set_sensitive(not disabled and can_stop)
        self.nav_buttons["dashboard"].set_sensitive(self.status_name == "Running" and not disabled)
        self.spinner.set_visible(disabled)

    def _show_error(self, message: str | None) -> None:
        visible = bool(message)
        self.error_label.set_text(message or "")
        self.error_box.set_visible(visible)

    def _schedule_status_refresh(self) -> bool:
        self._refresh_status()
        return GLib.SOURCE_CONTINUE

    def _refresh_status(self) -> None:
        if self.status_pending or self.busy:
            return
        self.status_pending = True

        def worker() -> None:
            try:
                result = subprocess.run(
                    [str(STATUS_SCRIPT), "--status-json"], capture_output=True, text=True,
                    timeout=12, check=False, cwd=PROJECT_ROOT,
                )
                payload = json.loads(result.stdout)
                error = payload.get("error")
                if result.returncode and not error:
                    error = result.stderr.strip() or f"Status command exited with code {result.returncode}."
            except Exception as exc:
                payload = {"status": "Error", "dashboard_running": False, "containers": 0}
                error = f"Could not read Compose status: {exc}"
            GLib.idle_add(self._apply_status, payload, error)

        threading.Thread(target=worker, daemon=True).start()

    def _apply_status(self, payload: dict, error: str | None) -> bool:
        self.status_pending = False
        self.dashboard_running = bool(payload.get("dashboard_running"))
        self.compose_containers = int(payload.get("containers", 0) or 0)
        state = "Error" if error else payload.get("status", "Error")
        if error:
            detail = error
        elif state == "Running":
            detail = "All required Compose services are passing their health checks."
        elif state == "Starting":
            detail = "DataForge services are starting or waiting for health checks."
        else:
            detail = ("No DataForge services are running; stopped containers can be cleaned up."
                      if self.compose_containers else "Start Services to bring up the DataForge stack.")
        self.status_count.set_text(f"{self.compose_containers} containers · airflow project")
        if self.last_verified_state != state:
            level = "SUCCESS" if state == "Running" else "ERROR" if state == "Error" else "INFO"
            self._append_log(f"Compose status verified: {state}.", level)
            self.last_verified_state = state
        self._show_error(self.action_error or error)
        self._set_services_status(state, detail)
        return GLib.SOURCE_REMOVE

    def _set_busy(self, busy: bool, detail: str) -> None:
        self.busy = busy
        if busy:
            self.spinner.start()
            self.progress.set_visible(True)
            self.progress.pulse()
            self.status_detail.set_text(detail)
            GLib.timeout_add(120, self._pulse_progress)
        else:
            self.spinner.stop()
            self.progress.set_visible(False)
        self._update_buttons()

    def _pulse_progress(self) -> bool:
        if not self.busy:
            return GLib.SOURCE_REMOVE
        self.progress.pulse()
        return GLib.SOURCE_CONTINUE

    def _run_action(self, args: list[str], action: str, detail: str) -> None:
        if self.busy:
            return
        self.action_error = None
        self._show_error(None)
        if action == "dashboard" and WebKit is None:
            message = "Install gir1.2-webkit-6.0 to embed the dashboard in this window."
            self._show_error(message)
            self._append_log(message, "ERROR")
            return
        self.busy = True
        if action == "start":
            self._set_services_status("Starting", "Starting the existing Compose project…")
        elif action == "stop":
            self._set_services_status("Stopping", "Stopping DataForge containers and network…")
            self.page_stack.set_visible_child_name("home")
            self._set_active_nav("home")
        self._set_busy(True, detail)
        self._append_log(detail, "INFO")

        def worker() -> None:
            output: list[str] = []
            try:
                process = subprocess.Popen(
                    args, cwd=PROJECT_ROOT, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, text=True, bufsize=1,
                )
                assert process.stdout is not None
                for line in process.stdout:
                    text = line.strip()
                    if not text:
                        continue
                    output.append(text)
                    if text.startswith("PROGRESS:"):
                        progress_text = text.removeprefix("PROGRESS:").strip()
                        GLib.idle_add(self.status_detail.set_text, progress_text)
                        GLib.idle_add(self._append_log, progress_text, "INFO")
                    elif text.startswith("ERROR:"):
                        error_text = text.removeprefix("ERROR:").strip()
                        GLib.idle_add(self._show_error, error_text)
                        GLib.idle_add(self._append_log, error_text, "ERROR")
                    else:
                        level = "WARNING" if "warning" in text.lower() else "INFO"
                        GLib.idle_add(self._append_log, text, level)
                return_code = process.wait()
                error = None if return_code == 0 else f"{action.title()} failed with exit code {return_code}."
                if error and output:
                    error += f" {output[-1]}"
            except Exception as exc:
                return_code = 1
                error = str(exc)
            GLib.idle_add(self._action_complete, action, return_code, error)

        threading.Thread(target=worker, daemon=True).start()

    def _action_complete(self, action: str, return_code: int, error: str | None) -> bool:
        self.busy = False
        self._set_busy(False, "")
        if error:
            self.action_error = error
            self._show_error(error)
            self._append_log(error, "ERROR")
        elif action == "start":
            self._append_log("All required Compose services are healthy.", "SUCCESS")
        elif action == "dashboard":
            self._append_log("Streamlit endpoint is ready; loading the embedded view.", "SUCCESS")
            self._show_dashboard()
        else:
            self.compose_containers = 0
            self.dashboard_running = False
            self.status_count.set_text("0 containers · airflow project")
            self._set_services_status("Stopped", "Compose containers and network removed; volumes preserved.")
            self._append_log("DataForge containers and network stopped; named volumes were preserved.", "SUCCESS")
            self.page_stack.set_visible_child_name("home")
            self._set_active_nav("home")
        self._refresh_status()
        return GLib.SOURCE_REMOVE

    def _start_services(self, *_args) -> None:
        self._run_action([str(START_SCRIPT), "--services-only"], "start", "Starting DataForge services…")

    def _open_dashboard(self, *_args) -> None:
        self._run_action([str(START_SCRIPT), "--dashboard-only"], "dashboard", "Preparing Streamlit dashboard…")

    def _stop_services(self, *_args) -> None:
        self._run_action([str(STOP_SCRIPT)], "stop", "Stopping DataForge services…")

    def _on_close_request(self, *_args) -> bool:
        if self.busy:
            self._show_error("Wait for the current operation to finish before closing the Control Center.")
            return True
        return False


if __name__ == "__main__":
    raise SystemExit(DataForgeControlCenter().run(None))
