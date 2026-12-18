"""The gateway's window (imgui_bundle). It runs on the main thread; the gateway runs on its own
event loop in another thread. The window reads ``GatewayCore.snapshot`` (rebuilt every 0.25 s)
and sends actions through ``GatewayCore.call``.
"""
from __future__ import annotations

import ctypes
from types import SimpleNamespace
import logging
import math
import os
import signal
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import imgui_bundle
import msgspec
from imgui_bundle import hello_imgui, imgui, immapp

from ..alpaca.config import FEEDS, Credentials
from . import about, look, settings as settings_mod, updates as updates_mod
from ..protocol import Status
from .core import Snapshot

NY = ZoneInfo("America/New_York")
RED = imgui.ImVec4(0.95, 0.30, 0.30, 1.0)
YELLOW = imgui.ImVec4(0.95, 0.80, 0.30, 1.0)
GREY = imgui.ImVec4(0.6, 0.6, 0.6, 1.0)
NEWER = imgui.ImVec4(0.22, 0.84, 0.36, 1.0)            # a newer version (text; as Brackfast's green LED)
LEVEL_COLORS = {"warning": YELLOW, "error": RED}
FONT_SIZE = 14.0                                         # pixels at 100 % display scaling
FONT_FILE = "fonts/Roboto/Roboto-Regular.ttf"            # in imgui_bundle's assets (as Brackfast)
ON = imgui.ImVec4(0.13, 0.55, 0.13, 1.0)               # Connection Status rows
OFF = imgui.ImVec4(0.75, 0.12, 0.12, 1.0)
# the account kind: blue paper, orange live (green / red stay the connections' up / down)
PAPER = imgui.ImVec4(0.21, 0.40, 0.78, 1.0)            # the PAPER ACCOUNT bar, the switch on Paper
LIVE = imgui.ImVec4(0.86, 0.42, 0.06, 1.0)             # the LIVE ACCOUNT bar, the switch on Live, its login button
LIVE_HOVER = imgui.ImVec4(0.95, 0.52, 0.14, 1.0)
LIVE_TEXT = imgui.ImVec4(1.00, 0.62, 0.25, 1.0)        # "Live" next to the switch
IDLE = imgui.ImVec4(0.30, 0.32, 0.35, 1.0)
TITLE_BG = imgui.ImVec4(0.0, 0.0, 0.0, 1.0)                       # black
TITLE_HEIGHT = 1.75                                 # the bar: times the frame height (as Brackfast)
TITLE_FONT = 1.2                                    # the title: times the font size
TITLE_TEXT = imgui.ImVec4(0.80, 0.82, 0.85, 1.0)
BUTTON_HOVER = imgui.ImVec4(1.0, 1.0, 1.0, 0.10)
CLOSE_HOVER = imgui.ImVec4(0.77, 0.17, 0.11, 1.0)     # Windows' close button red
LOGO_BACKGROUND = imgui.ImVec4(0x0C / 255, 0x0E / 255, 0x15 / 255, 1.0)   # the logo's colors (assets/logo.svg)
LOGO_BLUE = imgui.ImVec4(0x3B / 255, 0x6E / 255, 0xF5 / 255, 1.0)
LOGO_GREEN = imgui.ImVec4(0x22 / 255, 0xAB / 255, 0x94 / 255, 1.0)

log = logging.getLogger("brackfast_gateway.window")
_glfw_lib: Any = None


def shown_path(path: Path) -> str:
	"""A file's full path to name in the window: under %APPDATA% (Windows: %APPDATA%\\brackfastgw\\config.cfg) or the
	home folder as ~ (Linux, macOS: ~/.config/brackfastgw/config.cfg), else as it is."""
	path = Path(path).resolve()
	appdata = os.environ.get("APPDATA") if os.name == "nt" else None
	for base, shown in ((appdata, "%APPDATA%"), (str(Path.home()), "~")):
		if base:
			try:
				return os.path.join(shown, str(path.relative_to(Path(base).resolve())))
			except ValueError:
				pass
	return str(path)


def _ny(ts: datetime | None, fmt: str = "%H:%M:%S") -> str:
	return "" if ts is None else ts.astimezone(NY).strftime(fmt)


def _glfw() -> Any:
	"""The GLFW library the window runs on: imgui_bundle ships it next to its module (the same library,
	so the same GLFW state). None when it is not there."""
	global _glfw_lib
	if _glfw_lib is None:
		_glfw_lib = False
		names = {"win32": "glfw3.dll", "darwin": "libglfw.3.dylib"}
		folder = os.path.dirname(imgui_bundle.__file__)
		for name in (names.get(sys.platform, "libglfw.so.3"), "libglfw.so", "libglfw.dylib"):
			path = os.path.join(folder, name)
			if os.path.exists(path):
				try:
					lib = ctypes.CDLL(path)
					lib.glfwIconifyWindow.argtypes = [ctypes.c_void_p]
					lib.glfwIconifyWindow.restype = None
					lib.glfwSetWindowIcon.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p]
					lib.glfwSetWindowIcon.restype = None
					_glfw_lib = lib
					break
				except (OSError, AttributeError) as exc:
					log.debug("GLFW library %s: %s", path, exc)
	return _glfw_lib or None


def _pointer(handle: Any) -> int:
	"""A viewport's platform handle (the GLFW backend's GLFWwindow*) as an address; imgui_bundle hands
	it over as a PyCapsule."""
	if handle is None or isinstance(handle, int):
		return handle or 0
	get = ctypes.pythonapi.PyCapsule_GetPointer
	get.restype, get.argtypes = ctypes.c_void_p, [ctypes.py_object, ctypes.c_char_p]
	name = ctypes.pythonapi.PyCapsule_GetName
	name.restype, name.argtypes = ctypes.c_char_p, [ctypes.py_object]
	return get(handle, name(handle)) or 0


# Rounded corners of the OS windows (Windows 11), as pardus: imgui draws its windows square, so the Desktop Window
# Manager rounds each OS window (a dialog moved out of the window has its own). ROUND_SMALL (~4 px); square for a
# window covering a monitor or its work area (fullscreen, maximized), as Windows does. Windows 10 refuses it: no change.
DWMWA_WINDOW_CORNER_PREFERENCE = 33
CORNERS_ROUND_SMALL = 3
CORNERS_SQUARE = 1
_corners: dict[int, int] = {}                       # HWND -> the preference set
_corners_failed = False


def round_corners() -> None:
	"""Before every frame (callbacks.pre_new_frame): each OS window's corner preference, set when it changes."""
	global _corners_failed
	if sys.platform != "win32" or _corners_failed:
		return
	try:
		rects = []
		for m in imgui.get_platform_io().monitors:
			rects += [(m.main_pos, m.main_size), (m.work_pos, m.work_size)]
		now = {}
		for viewport in imgui.get_platform_io().viewports:
			hwnd = _pointer(viewport.platform_handle_raw) if viewport.platform_window_created else 0
			if not hwnd:
				continue
			p, s = viewport.pos, viewport.size
			full = any(abs(p.x - mp.x) < 1 and abs(p.y - mp.y) < 1 and abs(s.x - ms.x) < 1 and abs(s.y - ms.y) < 1
				for mp, ms in rects)
			want = CORNERS_SQUARE if full else CORNERS_ROUND_SMALL
			now[hwnd] = want
			if _corners.get(hwnd) != want:
				value = ctypes.c_int(want)
				ctypes.windll.dwmapi.DwmSetWindowAttribute(ctypes.c_void_p(hwnd), DWMWA_WINDOW_CORNER_PREFERENCE,
					ctypes.byref(value), ctypes.sizeof(value))
		_corners.clear()                                # closed windows out: a new one may get the same handle
		_corners.update(now)
	except Exception as exc:                            # never break a frame over this
		_corners_failed = True
		log.debug("rounded corners: %s", exc)


TITLE_MARGIN = 4.0                                 # px above and below a dialog's title, beyond the frame padding


def _begin_dialog(name: str, flags: int) -> bool:
	"""begin_popup_modal with a taller title bar, as Brackfast's: imgui sizes it from the frame padding when the
	window begins, so the padding is larger only for that."""
	pad = imgui.get_style().frame_padding
	imgui.push_style_var(imgui.StyleVar_.frame_padding, imgui.ImVec2(pad.x + TITLE_MARGIN, pad.y + TITLE_MARGIN))
	opened = imgui.begin_popup_modal(name, None, flags)[0]
	imgui.pop_style_var()
	return opened


def _clicked_outside() -> bool:
	"""In a dialog (between begin_popup_modal and end_popup): a mouse click outside it, so it should close, as
	Brackfast's. Outside: not over it nor over a popup of its own (a combo's list), which may reach past its edge.
	Not on its first frame: the click that opened it is outside it too."""
	if imgui.is_window_appearing() or not (imgui.is_mouse_clicked(imgui.MouseButton_.left)
			or imgui.is_mouse_clicked(imgui.MouseButton_.right)):
		return False
	if not imgui.is_window_focused(imgui.FocusedFlags_.root_and_child_windows):
		return False
	# root_and_child_windows takes the popups opened from it in (imgui's popup hierarchy)
	return not imgui.is_window_hovered(imgui.HoveredFlags_.root_and_child_windows
		| imgui.HoveredFlags_.allow_when_blocked_by_active_item)


def _row_height() -> float:
	"""Height of a Connection Status row (and of the account bar above the table)."""
	return imgui.get_frame_height() + 2 * imgui.get_style().cell_padding.y


def _round_corners(radius: float) -> None:
	"""Right after end_table: the table's corners rounded as the frames' (imgui's tables have none). Outside a
	quarter circle each corner is covered in the window's background, then the outer border is drawn again, rounded."""
	lo, hi = imgui.get_item_rect_min(), imgui.get_item_rect_max()       # the table's outer rect
	dl = imgui.get_window_draw_list()
	bg = imgui.get_color_u32(imgui.Col_.window_bg)
	for x, y, sx, sy in ((lo.x, lo.y, 1, 1), (hi.x, lo.y, -1, 1), (lo.x, hi.y, 1, -1), (hi.x, hi.y, -1, -1)):
		toward = math.atan2(-sy, -sx)                                    # from the arc's center to the corner
		dl.path_clear()
		dl.path_line_to(imgui.ImVec2(x, y))
		dl.path_arc_to(imgui.ImVec2(x + sx * radius, y + sy * radius), radius, toward - math.pi / 4,
			toward + math.pi / 4)
		dl.path_fill_concave(bg)
	dl.add_rect(lo, hi, imgui.get_color_u32(imgui.Col_.table_border_strong), radius)


def _logo(dl: imgui.ImDrawList, x: float, y: float, size: float) -> None:
	"""The gateway's logo (assets/logo.svg: its 256-unit drawing) at (x, y), ``size`` px square, as vector shapes."""
	s = size / 256
	p = lambda px, py: imgui.ImVec2(x + px * s, y + py * s)
	blue, green, dark = (imgui.get_color_u32(LOGO_BLUE), imgui.get_color_u32(LOGO_GREEN),
		imgui.get_color_u32(LOGO_BACKGROUND))
	dl.add_rect_filled(p(0, 0), p(256, 256), dark, 52 * s)             # the dark tile
	dl.add_line(p(40, 128), p(216, 128), green, max(1.5, 28 * s))      # app - gateway - broker
	for cx in (40, 216):
		dl.add_circle_filled(p(cx, 128), 30 * s, green)
	dl.add_rect_filled(p(72, 30), p(184, 226), blue, 34 * s)           # the gateway: a 28 wide blue frame
	dl.add_rect_filled(p(100, 58), p(156, 198), dark, 6 * s)
	dl.add_rect_filled(p(113, 100), p(143, 156), green, 6 * s)          # its light


def _gear(dl: imgui.ImDrawList, cx: float, cy: float, r: float, col: int) -> None:
	"""A settings gear: 8 teeth around a ring."""
	for k in range(8):
		a = k * math.pi / 4
		c, s = math.cos(a), math.sin(a)
		dl.add_line(imgui.ImVec2(cx + c * r * 0.7, cy + s * r * 0.7), imgui.ImVec2(cx + c * r * 1.15, cy + s * r * 1.15),
			col, max(1.5, r * 0.32))
	dl.add_circle(imgui.ImVec2(cx, cy), r * 0.68, col, 0, max(1.2, r * 0.24))


def minimize_os_window(viewport: imgui.ImGuiViewport) -> None:
	"""Minimize the OS window an imgui window lives in (restored from the taskbar)."""
	lib = _glfw()
	handle = _pointer(viewport.platform_handle) if lib is not None else 0
	if handle:
		lib.glfwIconifyWindow(handle)
	else:
		log.warning("minimize: no GLFW window handle")


def set_app_id() -> None:
	"""Windows: the gateway's own taskbar group. Without it the taskbar groups the gateway with every program
	that runs on the same python.exe (Brackfast, for one) and shows that group's icon instead of ours."""
	if sys.platform != "win32":
		return
	try:
		ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("Brackfast.Gateway")
	except (OSError, AttributeError) as exc:
		log.debug("app id: %s", exc)


class _GLFWimage(ctypes.Structure):
	_fields_ = [("width", ctypes.c_int), ("height", ctypes.c_int), ("pixels", ctypes.c_void_p)]


_icon_set: set[int] = set()                         # windows (GLFWwindow*) that have the icon
_icon_images: Any = None                            # the GLFWimage array and its pixel buffers (kept alive)


def set_window_icon(viewport: imgui.ImGuiViewport) -> None:
	"""The gateway's icon (icon_data.py) on the OS window an imgui window lives in: its title and taskbar
	button. Once per window; Windows and X11 (Wayland ignores window icons)."""
	global _icon_images
	lib = _glfw()
	handle = _pointer(viewport.platform_handle) if lib is not None else 0
	if not handle or handle in _icon_set:
		return
	_icon_set.add(handle)
	if _icon_images is None:
		import base64
		import zlib
		from .icon_data import ICONS
		buffers = [(n, ctypes.create_string_buffer(zlib.decompress(base64.b64decode("".join(data)))))
			for n, data in ICONS]
		images = (_GLFWimage * len(buffers))(*(_GLFWimage(n, n, ctypes.addressof(b)) for n, b in buffers))
		_icon_images = (images, buffers)
	images = _icon_images[0]
	try:
		lib.glfwSetWindowIcon(handle, len(images), ctypes.addressof(images))
	except (OSError, AttributeError) as exc:
		log.debug("window icon: %s", exc)


class GatewayWindow:
	def __init__(self, launcher: Any, update_check: Any = None, minimized: bool = False) -> None:
		self.minimized = minimized                               # started by an app: minimized once the window exists
		self.exit_requested = False                              # set from another thread (the owner watch): close
		self.launcher = launcher                                 # app.Launcher: starts / holds the gateway
		self.updates = update_check or updates_mod.UpdateCheck()    # Settings -> About, and the note under the account
		self.update_closed = ""                                  # the version whose note was closed with its x
		self.login = {"key_id": "", "secret_key": ""}           # the login form (memory only, never stored)
		self.login_error = ""
		self.login_env = launcher.config.environment            # the Paper / Live switch
		self.knob = 1.0 if self.login_env == "live" else 0.0   # its animated position
		self.center = imgui.ImVec2(450, 370)                   # of the gateway window: popups open there
		self.confirm: tuple[str, str, list] | None = None    # (title, text, [(button, action)]): _ask
		self.form: dict[str, str] = {}                          # the settings dialog's fields
		self.form_message = ""
		self.settings_requested = False
		self.settings_open = False                  # the settings dialog is open this frame
		self.settings_close = False                 # closed by the next frame (a restart was confirmed)
		self.interrupts = 0                        # CTRL-C presses in the console (_interrupt)
		self.quitting = False
		self.settings_pane = imgui.ImVec2(0, 0)       # the largest settings tab seen: its pane's size (all tabs take it)
		self.title = "Brackfast Gateway"

	def run(self) -> None:
		"""The OS main window stays hidden: the gateway's window is a Dear ImGui window in an OS window
		of its own (multi-viewports), with imgui's dark title bar instead of the system's. No ini file:
		size and place are the defaults at every start."""
		live = self.launcher.environment == "live"
		self.title = f"Brackfast Gateway - {'LIVE' if live else 'paper'}"
		set_app_id()                                 # before the first window: our own taskbar group
		params = hello_imgui.RunnerParams()
		params.app_window_params.window_title = self.title
		params.app_window_params.hidden = True
		params.imgui_window_params.enable_viewports = True
		params.imgui_window_params.default_imgui_window_type = hello_imgui.DefaultImGuiWindowType.no_default_window
		params.imgui_window_params.show_menu_bar = False
		params.imgui_window_params.show_status_bar = False
		params.imgui_window_params.tweaked_theme.theme = hello_imgui.ImGuiTheme_.so_dark_accent_blue
		params.imgui_window_params.remember_theme = False
		params.ini_disable = True
		params.fps_idling.fps_idle = 4.0
		params.callbacks.show_gui = self.gui
		params.callbacks.post_init = self._post_init
		params.callbacks.pre_new_frame = self._pre_new_frame
		params.callbacks.setup_imgui_style = self._style
		params.callbacks.load_additional_fonts = self._fonts
		# CTRL-C in the console: a KeyboardInterrupt would end the window loop from inside a callback (a traceback, the
		# gateway not stopped); instead the next frame quits as the window's Quit does, without asking. A second CTRL-C
		# while it stops: the window closes at once (main still stops the gateway)
		previous = signal.signal(signal.SIGINT, self._interrupt)
		try:
			immapp.run(params)
		finally:
			signal.signal(signal.SIGINT, previous)

	def _interrupt(self, _signum: int, _frame: Any) -> None:
		self.interrupts += 1

	@staticmethod
	def _fonts() -> None:
		"""Roboto (imgui_bundle's assets, Apache License 2.0) instead of Hello ImGui's default font."""
		hello_imgui.load_font(FONT_FILE, FONT_SIZE)

	@staticmethod
	def _style() -> None:
		"""After the theme: the font size (ImGui >= 1.92 scales its fonts to it). The check marks grey instead of the
		theme's blue (the only blue in the grey theme), a checked box as an unchecked one; as Brackfast."""
		style = imgui.get_style()
		style.font_size_base = FONT_SIZE
		look.apply(style)                        # flat buttons, no border shadow, 2 px corners, 20 px controls (look.py)
		style.set_color_(imgui.Col_.check_mark, imgui.ImVec4(0.88, 0.88, 0.88, 1.0))
		style.set_color_(imgui.Col_.checkbox_selected_bg, style.color_(imgui.Col_.frame_bg))
		# the selected row of lists, combos and tables (the stock feed's current entry) in Brackfast's blue (#3B6EF5),
		# lighter while hovered; as Brackfast's and Chartfast's
		blue = (0x3B / 255, 0x6E / 255, 0xF5 / 255)
		style.set_color_(imgui.Col_.header, imgui.ImVec4(*blue, 0.60))
		style.set_color_(imgui.Col_.header_hovered, imgui.ImVec4(*blue, 0.35))
		style.set_color_(imgui.Col_.header_active, imgui.ImVec4(*blue, 0.75))

	@staticmethod
	def _pre_new_frame() -> None:
		"""Before each frame: the OS windows' rounded corners, and no docking (a window dragged onto another
		became tabs of one window that could not be separated again). Each frame, as hello_imgui switches it on
		after post_init; off, imgui also undocks what was docked."""
		imgui.get_io().config_flags &= ~imgui.ConfigFlags_.docking_enable
		round_corners()

	@staticmethod
	def _post_init() -> None:
		io = imgui.get_io()
		io.config_viewports_no_auto_merge = True    # never into the hidden main window
		io.config_windows_move_from_title_bar_only = True    # no imgui title bar: only our bar moves it

	# -- frame --------------------------------------------------------------------------

	def gui(self) -> None:
		launcher = self.launcher
		if self.exit_requested and launcher.core is None:
			hello_imgui.get_runner_params().app_shall_exit = True
			return
		if self.interrupts:
			if self.interrupts > 1 or launcher.core is None:
				hello_imgui.get_runner_params().app_shall_exit = True
			elif not self.quitting:
				self.quitting = True
				log.info("CTRL-C: stopping the gateway")
				self._quit()
		self.settings_open = False                  # _settings_popup: the confirmation then opens on top of it
		if launcher.poll_restart():
			pass                                    # stopping for a restart (Settings, Save): not the end of the window
		elif launcher.failed_start():
			if self.quitting:                        # Quit while starting (IB Gateway not running): the end, not
				hello_imgui.get_runner_params().app_shall_exit = True     # the login dialog (2026-12-18)
				return
			self.login_error = str(launcher.error)              # e.g. wrong keys: back to the login form
			launcher.reset()
		elif launcher.thread is not None and not launcher.thread.is_alive():
			hello_imgui.get_runner_params().app_shall_exit = True
			return
		imgui.set_next_window_pos(imgui.ImVec2(200, 120), imgui.Cond_.appearing)
		imgui.set_next_window_size(imgui.ImVec2(500, 500), imgui.Cond_.appearing)
		imgui.push_style_var(imgui.StyleVar_.window_padding, imgui.ImVec2(0, 0))
		imgui.begin(f"{self.title}###gateway", None, imgui.WindowFlags_.no_title_bar | imgui.WindowFlags_.no_collapse
			| imgui.WindowFlags_.no_scrollbar | imgui.WindowFlags_.no_scroll_with_mouse)
		imgui.pop_style_var()
		wp, ws = imgui.get_window_pos(), imgui.get_window_size()
		self.center = imgui.ImVec2(wp.x + ws.x / 2, wp.y + ws.y / 2)
		set_window_icon(imgui.get_window_viewport())    # once per OS window: the gateway's icon
		if self.minimized and imgui.get_window_viewport().platform_window_created:
			self.minimized = False
			minimize_os_window(imgui.get_window_viewport())    # started by an app: in the taskbar, not in the way
		self._title_bar()
		imgui.begin_child("body", imgui.ImVec2(0, 0), imgui.ChildFlags_.always_use_window_padding)
		core = launcher.core
		snap = core.snapshot if core is not None else None
		if core is None:
			self._header(self._offline_snapshot())    # the regular view, all down, the login dialog on top
			if launcher.source(self.login_env) == "ibkr":
				self._ib_popup()
			else:
				self._login_popup()
		elif snap is None:
			at = imgui.get_cursor_pos()              # Settings reachable while starting too (a wrong IB port)
			side = _row_height()
			imgui.set_cursor_pos(imgui.ImVec2(at.x + imgui.get_content_region_avail().x - side * 1.3, at.y))
			self._settings_button(side)
			imgui.set_cursor_pos(at)
			imgui.text(f"starting ... ({core.status.state} {core.status.text})")
			waiting = next((e for e in reversed(core.events) if e.level != "info"), None)
			if waiting is not None:                  # IB Gateway / TWS not reached yet: why
				imgui.push_text_wrap_pos(0)
				imgui.text_colored(GREY, waiting.text)
				imgui.pop_text_wrap_pos()
		else:
			self._header(snap)
			# Clients / Log in a frame with their tabs, as Brackfast's Positions / Orders / Log (the separator above them
			# before: the frame's edge now)
			imgui.begin_child("tabs_frame", imgui.ImVec2(0, 0), imgui.ChildFlags_.borders)
			if imgui.begin_tab_bar("tabs"):
				for name, draw in (("Clients", self._clients), ("Log", self._log), ("Cache", self._cache)):
					if imgui.begin_tab_item(name)[0]:
						draw(snap)
						imgui.end_tab_item()
				imgui.end_tab_bar()
			imgui.end_child()
		self._settings_popup()
		if not self.settings_open:                   # else drawn inside the settings dialog
			self._confirm_popup()
		imgui.end_child()
		imgui.end()

	def _title_bar(self) -> None:
		"""Our own title bar: the name on the left, minimize and close on the right; dragging it moves the
		window (and with it its OS window)."""
		height = round(imgui.get_frame_height() * TITLE_HEIGHT)
		button_w = round(height * 1.4)
		pos = imgui.get_cursor_screen_pos()
		width = imgui.get_window_width()
		dl = imgui.get_window_draw_list()
		dl.add_rect_filled(pos, imgui.ImVec2(pos.x + width, pos.y + height), imgui.get_color_u32(TITLE_BG))
		text_h = round(imgui.get_font_size() * TITLE_FONT)
		logo = round(height * 0.78)
		_logo(dl, pos.x + 10, pos.y + (height - logo) / 2, logo)
		dl.add_text(imgui.get_font(), text_h, imgui.ImVec2(pos.x + 10 + logo + 8, pos.y + (height - text_h) / 2),
			imgui.get_color_u32(TITLE_TEXT), "Brackfast Gateway")

		# (the gear went to the account bar's right end 2026-12-17, asked for, as Charts' to its toolbar)
		buttons = ("minimize", "close")
		imgui.set_cursor_screen_pos(pos)
		imgui.invisible_button("##drag", imgui.ImVec2(max(1.0, width - len(buttons) * button_w), height))
		if imgui.is_item_active() and imgui.is_mouse_dragging(imgui.MouseButton_.left, 0.0):
			delta = imgui.get_io().mouse_delta
			wp = imgui.get_window_pos()
			imgui.set_window_pos(imgui.ImVec2(wp.x + delta.x, wp.y + delta.y))

		for i, name in enumerate(buttons):
			x = pos.x + width - (len(buttons) - i) * button_w
			imgui.set_cursor_screen_pos(imgui.ImVec2(x, pos.y))
			clicked = imgui.invisible_button(f"##{name}", imgui.ImVec2(button_w, height))
			hovered = imgui.is_item_hovered()
			if hovered:
				dl.add_rect_filled(imgui.ImVec2(x, pos.y), imgui.ImVec2(x + button_w, pos.y + height),
					imgui.get_color_u32(CLOSE_HOVER if name == "close" else BUTTON_HOVER))
			cx, cy, s = x + button_w / 2, pos.y + height / 2, round(height * 0.16)
			col = imgui.get_color_u32(imgui.ImVec4(1, 1, 1, 1) if hovered else TITLE_TEXT)
			if name == "minimize":
				dl.add_line(imgui.ImVec2(cx - s, cy), imgui.ImVec2(cx + s, cy), col, 1.0)
			else:
				dl.add_line(imgui.ImVec2(cx - s, cy - s), imgui.ImVec2(cx + s, cy + s), col, 1.0)
				dl.add_line(imgui.ImVec2(cx - s, cy + s), imgui.ImVec2(cx + s, cy - s), col, 1.0)
			if clicked:
				if name == "minimize":
					minimize_os_window(imgui.get_window_viewport())
				else:
					self._ask("Quit Gateway?", "Connected clients lose their connection.", self._quit)
		imgui.set_cursor_screen_pos(imgui.ImVec2(pos.x, pos.y + height))

	# -- settings --------------------------------------------------------------------------

	def _open_settings(self) -> None:
		"""The gateway's settings into the dialog's fields (_settings_popup opens it)."""
		env = self._environment()
		s = settings_mod.load(env)
		self.form = {
			"stock_feed": s.stock_feed or self.launcher.config.stock_feed,
			"port": s.port_for(env),
			"local_only": s.local_only,
			"exceptions": ", ".join(s.exceptions),
			"quote_interval_ms": s.quote_interval_ms,
			"bar_interval_ms": s.bar_interval_ms,
			"check_updates": s.check_updates,
			"data_source": s.data_source if s.data_source in settings_mod.SOURCES else "alpaca",
			"ib_host": s.ib_host,
			"ib_port": s.ib_port,
			"ib_client_id": s.ib_client_id,
			"bar_cache": s.bar_cache,
			"bar_cache_mb": s.bar_cache_mb,
			"simulate": s.simulate,
			"sim_cash": s.sim_cash,
			"sim_all_hours": s.sim_all_hours,
		}
		self.form_message = ""
		self.settings_requested = True

	def _settings_popup(self) -> None:
		if self.settings_requested:
			self.settings_requested = False
			imgui.open_popup("Settings")
		self._center_next()
		if not _begin_dialog("Settings", imgui.WindowFlags_.always_auto_resize):
			return
		if self.settings_close:                     # a restart confirmed: the settings dialog goes with its question
			self.settings_close = False
			imgui.close_current_popup()
			imgui.end_popup()
			return
		self.settings_open = True
		about_tab = False
		# one frame around the tabs and the open tab's content, as Brackfast's settings (the tabs sat above a framed
		# pane before, as if in the air)
		imgui.begin_child("settings_frame", imgui.ImVec2(0, 0), imgui.ChildFlags_.borders | imgui.ChildFlags_.auto_resize_x
			| imgui.ChildFlags_.auto_resize_y | imgui.ChildFlags_.always_use_window_padding)
		if imgui.begin_tab_bar("settings_tabs"):
			if imgui.begin_tab_item("Gateway")[0]:
				self._pane_begin()
				self._gateway_tab()
				self._pane_end()
				imgui.end_tab_item()
			if imgui.begin_tab_item("Simulation")[0]:
				self._pane_begin()
				self._simulation_tab()
				self._pane_end()
				imgui.end_tab_item()
			if imgui.begin_tab_item("About")[0]:
				about_tab = True
				self._pane_begin()
				self._about_tab()
				self._pane_end()
				imgui.end_tab_item()
			imgui.end_tab_bar()
		imgui.end_child()                        # settings_frame
		if self.form_message and not about_tab:    # under the tabs: Save is for all of them
			imgui.text_colored(YELLOW, self.form_message)
		imgui.spacing()
		imgui.begin_disabled(about_tab)
		if look.button("Save", imgui.ImVec2(90, 0)):
			self._save_settings()
		imgui.end_disabled()
		imgui.same_line()
		closing = look.button("Close", imgui.ImVec2(90, 0)) or imgui.is_key_pressed(imgui.Key.escape) or _clicked_outside()
		if closing and self.confirm is None:            # ESC with a question open: the question's Cancel only
			imgui.close_current_popup()                 # as Close: unsaved changes stay unsaved
		self._confirm_popup()                          # its questions (restart, reset) on top of it
		imgui.end_popup()

	def _save_settings(self) -> None:
		"""Save: the dialog's fields into the settings file; a restart offered when the running gateway's differ."""
		f = self.form
		try:
			exceptions = settings_mod.parse_exceptions(f["exceptions"])
		except ValueError as exc:
			self.form_message = f"Not saved: exceptions: {exc}."
			return
		s = settings_mod.GatewaySettings(stock_feed=f["stock_feed"], port=f["port"], local_only=f["local_only"],
			exceptions=exceptions,
			quote_interval_ms=f["quote_interval_ms"], bar_interval_ms=f["bar_interval_ms"],
			check_updates=f.get("check_updates", True), simulate=f["simulate"], sim_cash=f["sim_cash"],
			bar_cache=f["bar_cache"], bar_cache_mb=f["bar_cache_mb"], data_source=f["data_source"],
			sim_all_hours=f["sim_all_hours"], ib_host=f["ib_host"].strip() or "127.0.0.1", ib_port=f["ib_port"],
			ib_client_id=f["ib_client_id"])
		try:
			settings_mod.save(self._environment(), s)
			if self._needs_restart(s):
				self.form_message = "Saved. The new settings apply after a restart."
				log.info("settings saved to %s; they apply after a restart", settings_mod.path())
				self._ask("Restart the gateway now?", "The new settings apply after a restart.\n"
					"Connected clients lose their connection meanwhile.", self._restart)
			else:
				self.form_message = "Saved."
				log.info("settings saved to %s", settings_mod.path())
		except OSError as exc:
			self.form_message = f"Not saved: {exc}"

	def _needs_restart(self, saved: settings_mod.GatewaySettings) -> bool:
		"""Settings saved while the gateway runs: whether they differ from those it started with (Check for updates
		at start aside: it is read at the start only, nothing to restart for)."""
		started = self.launcher.settings
		if self.launcher.core is None or started is None:
			return False                             # at the login dialog: the next start reads them
		return msgspec.structs.replace(saved, check_updates=started.check_updates) != started

	def _restart(self) -> None:
		"""Restart the gateway confirmed: stopped, then started again with the new settings (Launcher.poll_restart)."""
		why = self.launcher.restart()
		if why:
			self.form_message = f"Not restarted: {why}."
		else:
			self.settings_close = True

	def _pane_begin(self) -> None:
		"""The open tab in a pane (framed with the tabs: settings_frame), as large as the largest tab seen (as Brackfast's settings): the dialog
		keeps its size when the tab changes."""
		imgui.set_next_window_size_constraints(self.settings_pane, imgui.ImVec2(1e6, 1e6))
		imgui.begin_child("pane", imgui.ImVec2(0, 0), imgui.ChildFlags_.auto_resize_x | imgui.ChildFlags_.auto_resize_y)

	def _pane_end(self) -> None:
		imgui.end_child()
		size = imgui.get_item_rect_size()                 # a tab larger than the others: the pane grows for all
		self.settings_pane = imgui.ImVec2(max(self.settings_pane.x, size.x), max(self.settings_pane.y, size.y))

	def _labels(self, *texts: str):
		"""A tab's ``label(text)``: the text, then the next field in the fields' column (after the widest of
		``texts``, from where the pane's content starts). Also returns the column's x and the fields' width."""
		label_w = (imgui.get_cursor_pos_x() + max(imgui.calc_text_size(t).x for t in texts)
			+ 2 * imgui.get_style().item_spacing.x)
		field_w = imgui.get_font_size() * 16

		def label(text: str) -> None:
			imgui.align_text_to_frame_padding()
			imgui.text(text)
			imgui.same_line(label_w)
			imgui.set_next_item_width(field_w)
		return label, label_w, field_w

	def _settings_header(self) -> None:
		env = self._environment()
		imgui.text_colored(GREY, f"Settings of the {env} gateway")
		if imgui.is_item_hovered():
			imgui.set_tooltip(f"{settings_mod.path()}\nCredentials: {self.launcher.config.path} (only read)")
		imgui.spacing()

	def _gateway_tab(self) -> None:
		"""The settings of the gateway running (paper or live): data source, its own settings (Alpaca: the data
		feed), port, local only, update intervals, the bar cache. A setting the chosen source does not have is not
		shown (``settings.applies``)."""
		f = self.form
		self._settings_header()
		label, label_w, field_w = self._labels("Broker", "Data feed", "IB host", "IB port", "Client ID", "Socket Port",
			"Exceptions", "Quotes", "Forming bar", "At most")
		label("Broker")
		sources = list(settings_mod.SOURCES)
		changed, i = imgui.combo("##data_source", sources.index(f["data_source"]), list(settings_mod.SOURCES.values()))
		if changed:
			f["data_source"] = sources[i]
		if settings_mod.applies("stock_feed", f["data_source"]):
			label("Data feed")
			feeds = list(FEEDS)
			changed, i = imgui.combo("##stock_feed", feeds.index(f["stock_feed"]) if f["stock_feed"] in feeds else 0, feeds)
			if changed:
				f["stock_feed"] = feeds[i]
			imgui.text_colored(GREY, "iex: free  |  sip: all exchanges (paid)  |  delayed_sip: 15 min")
		if settings_mod.applies("ib_host", f["data_source"]):
			label("IB host")
			_, f["ib_host"] = imgui.input_text("##ib_host", f["ib_host"])
			label("IB port")
			changed, value = imgui.input_int("##ib_port", f["ib_port"], 0, 0)
			if changed:
				f["ib_port"] = max(1, min(value, 65535))
			label("Client ID")
			changed, value = imgui.input_int("##ib_client_id", f["ib_client_id"], 0, 0)
			if changed:
				f["ib_client_id"] = max(0, value)
			if imgui.is_item_hovered():
				imgui.set_tooltip("The gateway's id at IB. Keep it: IB lets only the client id that placed an order\n"
					"change or cancel it. Each program connected to IB needs its own id.")
			imgui.text_colored(GREY, "Start IB Gateway or TWS and log in there; enable its API (Configure,\n"
				"Settings, API). IB Gateway: 4002 paper, 4001 live; TWS: 7497 paper, 7496 live.")
		label("Socket Port")
		changed, port = imgui.input_int("##port", f["port"], 0, 0)
		if changed:
			f["port"] = max(1, min(port, 65535))
		_, f["local_only"] = imgui.checkbox("Allow local connections only", f["local_only"])
		imgui.begin_disabled(not f["local_only"])       # without local only every computer is accepted anyway
		label("Exceptions")
		_, f["exceptions"] = imgui.input_text_with_hint("##exceptions", "e.g. 192.168.1.20, 192.168.1.21",
			f["exceptions"])
		imgui.end_disabled()
		if imgui.is_item_hovered(imgui.HoveredFlags_.allow_when_disabled):
			imgui.set_tooltip("Other computers accepted although local connections only: their IP addresses,\n"
				"separated by commas (a whole network as 192.168.1.0/24). Each of them can trade the account.")
		if not f["local_only"]:
			imgui.text_colored(RED, "Any computer that reaches this port can trade the account.")
		imgui.spacing()
		imgui.text("Updates to the clients, per symbol")
		label("Quotes")
		changed, value = imgui.input_int("ms##quotes", f["quote_interval_ms"], 10, 100)
		if changed:
			f["quote_interval_ms"] = max(10, min(value, 10_000))
		label("Forming bar")
		changed, value = imgui.input_int("ms##bars", f["bar_interval_ms"], 10, 100)
		if changed:
			f["bar_interval_ms"] = max(10, min(value, 60_000))
		imgui.text_colored(GREY, "at most every ... ms (quotes: the newest; the bar: when it changed)")
		imgui.spacing()
		self._bar_cache_settings(label)

	def _bar_cache_settings(self, label) -> None:
		"""Settings -> Gateway: historical bars kept on disk (barcache.py), a file per data source."""
		f = self.form
		_, f["bar_cache"] = imgui.checkbox("Keep historical bars on disk", f["bar_cache"])
		if imgui.is_item_hovered():
			imgui.set_tooltip("A chart's history is asked from the data source once; later only what is missing (the newest\n"
				"bars always). One file per data source (each of Alpaca's feeds its own), as their bars differ.")
		imgui.begin_disabled(not f["bar_cache"])
		label("At most")
		imgui.set_next_item_width(imgui.get_font_size() * 6)     # a short number: the dialog keeps its width
		changed, value = imgui.input_int("MB per data source##bar_cache_mb", f["bar_cache_mb"], 0, 0)
		if changed:
			f["bar_cache_mb"] = max(10, min(value, 100_000))
		imgui.end_disabled()

	def _simulation_tab(self) -> None:
		"""Settings -> Simulation: the simulated account (sim.py). With a data source that has an account (Alpaca)
		it is a choice; with one that has none the account is always simulated, and the choice is
		not shown."""
		f = self.form
		self._settings_header()
		label, _label_w, _field_w = self._labels("Starting cash")
		source = settings_mod.SOURCES[f["data_source"]].split(" (")[0]
		choice = settings_mod.applies("simulate", f["data_source"])
		if choice:
			_, f["simulate"] = imgui.checkbox("Simulated account", f["simulate"])
			if imgui.is_item_hovered():
				imgui.set_tooltip(f"Orders stay in the gateway and fill from {source}'s quotes (buys at the ask, sells at\n"
					f"the bid); no order reaches {source}. Clients see a paper account named SIMULATED.")
		else:
			imgui.text_colored(GREY, f"{source} has no account: the account is always simulated.")
		imgui.begin_disabled(choice and not f["simulate"])
		label("Starting cash")
		changed, value = imgui.input_double("##sim_cash", f["sim_cash"], 0.0, 0.0, "%.0f")
		if changed:
			f["sim_cash"] = max(1.0, min(value, 1e9))
		_, f["sim_all_hours"] = imgui.checkbox("Fill outside regular hours", f["sim_all_hours"])
		if imgui.is_item_hovered():
			imgui.set_tooltip("Off: fills from 09:30 to 16:00 New York, as at the exchange. On: whenever there is a\n"
				"price, also the last one of a closed market (for trying things out in the evening).")
		imgui.end_disabled()
		core = self.launcher.core
		if core is not None and core.simulated:
			if (core.alpaca is not None and self.launcher.simulate_arg
					and not settings_mod.load(self._environment()).simulate):
				imgui.text_colored(GREY, "This start is simulated by --simulate, whatever is set here.")
			imgui.spacing()
			if look.button("Reset the simulated account"):
				self._ask("Reset the simulated account?", "Its orders are canceled, its positions removed, the cash is "
					"the starting cash again.", lambda: core.call(core.reset_simulation))

	def _about_tab(self) -> None:
		"""Settings -> About: version, license, updates, and where the third-party licenses are (Open the licenses:
		THIRD-PARTY-LICENSES.txt in the system's viewer)."""
		style = imgui.get_style()
		width = max(imgui.get_font_size() * 24, self.settings_pane.x - 2 * style.window_padding.x)
		imgui.push_text_wrap_pos(imgui.get_cursor_pos_x() + width)
		imgui.text(about.title())
		imgui.text_colored(GREY, about.LICENSE)
		imgui.text_colored(GREY, about.DISCLAIMER)
		imgui.pop_text_wrap_pos()
		imgui.spacing()
		self._updates_section(width)
		imgui.spacing()
		imgui.separator()
		imgui.spacing()
		# the third-party licenses ship as THIRD-PARTY-LICENSES.txt next to the launcher; the tab only points there
		imgui.push_text_wrap_pos(imgui.get_cursor_pos_x() + width)
		imgui.text_colored(GREY, "The gateway uses third-party software (Python, Dear ImGui, aiohttp and others). "
			f"Their licenses: {about.LICENSES_FILE} next to the launcher.")
		imgui.pop_text_wrap_pos()
		if look.button("Open the licenses"):
			from .app import program_folder
			try:
				about.open_licenses(program_folder())
			except OSError as exc:
				log.warning("cannot open the licenses: %s", exc)

	def _quit(self) -> None:
		self.quitting = True
		if self.launcher.core is not None:
			self.launcher.core.request_stop()        # the window closes when the gateway has stopped
		else:
			hello_imgui.get_runner_params().app_shall_exit = True

	def _environment(self) -> str:
		"""The running gateway's environment, or the one chosen in the login dialog."""
		return self.launcher.environment if self.launcher.core is not None else self.login_env

	def _center_next(self) -> None:
		imgui.set_next_window_pos(self.center, imgui.Cond_.appearing, imgui.ImVec2(0.5, 0.5))

	def _offline_snapshot(self) -> Any:
		"""What the regular view shows before the login: every connection down."""
		launcher, env = self.launcher, self.login_env
		settings = settings_mod.load(env)
		host = launcher.host_arg or settings.host
		port = launcher.port_arg or settings.port_for(env)
		return SimpleNamespace(environment=env, provider="IB" if launcher.source(env) == "ibkr" else "Alpaca", simulated=settings.simulate or launcher.simulate_arg, account=None, rest_ok=False, market_symbols=0, clients=[],
			feed=settings.stock_feed or launcher.config.stock_feed, address=f"ws://{host}:{port}/",
			status=Status(state="not logged in"))

	def _login_popup(self) -> None:
		"""config.cfg has no credentials: ask for them (and paper / live) on top of the window. Kept in
		memory for this run only."""
		if not imgui.is_popup_open("Log in"):
			imgui.open_popup("Log in")
		self._center_next()
		flags = imgui.WindowFlags_.always_auto_resize | imgui.WindowFlags_.no_move
		if not _begin_dialog("Log in", flags):
			return
		width = imgui.get_font_size() * 24
		imgui.text("Alpaca API key")
		imgui.spacing()
		label_w = imgui.calc_text_size("Secret Key").x + 2 * imgui.get_style().item_spacing.x
		imgui.align_text_to_frame_padding()
		imgui.text("Account")
		imgui.same_line(label_w)
		self.login_env = "live" if self._switch(self.login_env == "live") else "paper"
		imgui.align_text_to_frame_padding()
		imgui.text("Key ID")
		imgui.same_line(label_w)
		imgui.set_next_item_width(width - label_w)
		_, self.login["key_id"] = imgui.input_text("##key_id", self.login["key_id"])
		imgui.align_text_to_frame_padding()
		imgui.text("Secret Key")
		imgui.same_line(label_w)
		imgui.set_next_item_width(width - label_w)
		entered, self.login["secret_key"] = imgui.input_text("##secret_key", self.login["secret_key"],
			imgui.InputTextFlags_.password | imgui.InputTextFlags_.enter_returns_true)
		imgui.spacing()
		live = self.login_env == "live"
		ready = bool(self.login["key_id"].strip() and self.login["secret_key"].strip())
		imgui.begin_disabled(not ready)
		if live:
			imgui.push_style_color(imgui.Col_.button, LIVE)
			imgui.push_style_color(imgui.Col_.button_hovered, LIVE_HOVER)
		clicked = look.button("Log in to LIVE account" if live else "Log in", imgui.ImVec2(width * 0.5, 0))
		if live:
			imgui.pop_style_color(2)
		imgui.end_disabled()
		if (clicked or entered) and ready:
			self.login_error = ""
			self.launcher.start(Credentials(self.login["key_id"].strip(), self.login["secret_key"].strip()),
				self.login_env)
			self.login = {"key_id": "", "secret_key": ""}
			imgui.close_current_popup()
		imgui.same_line()
		if look.button("Settings", imgui.ImVec2(width * 0.22, 0)):
			self._open_settings()
		imgui.same_line()
		if look.button("Quit", imgui.ImVec2(-1, 0)):
			hello_imgui.get_runner_params().app_shall_exit = True
		if self.login_error:
			imgui.spacing()
			imgui.push_text_wrap_pos(width)
			imgui.text_colored(RED, f"Login failed: {self.login_error}")
			imgui.pop_text_wrap_pos()
		imgui.spacing()
		imgui.separator()
		imgui.push_text_wrap_pos(width)
		imgui.text_colored(GREY, "Note: credentials entered here are not stored. To skip this at start, put key_id "
			f"and secret_key into {shown_path(self.launcher.config.path)}.")
		imgui.pop_text_wrap_pos()
		if imgui.is_item_hovered():
			imgui.set_tooltip(str(self.launcher.config.path))
		self._settings_popup()                   # opened from here: nested in this dialog
		imgui.end_popup()

	def _ib_popup(self) -> None:
		"""Interactive Brokers did not start (IB Gateway / TWS logged in to the other kind of account, ...): why, and a
		new try. Nothing to enter: the user logs in at IB Gateway / TWS."""
		if not imgui.is_popup_open("Log in"):
			imgui.open_popup("Log in")
		self._center_next()
		if not _begin_dialog("Log in", imgui.WindowFlags_.always_auto_resize | imgui.WindowFlags_.no_move):
			return
		width = imgui.get_font_size() * 24
		imgui.text("Interactive Brokers")
		imgui.spacing()
		imgui.align_text_to_frame_padding()
		imgui.text("Account")
		imgui.same_line()
		self.login_env = "live" if self._switch(self.login_env == "live") else "paper"
		imgui.spacing()
		live = self.login_env == "live"
		if live:
			imgui.push_style_color(imgui.Col_.button, LIVE)
			imgui.push_style_color(imgui.Col_.button_hovered, LIVE_HOVER)
		clicked = look.button("Connect to LIVE account" if live else "Connect", imgui.ImVec2(width * 0.5, 0))
		if live:
			imgui.pop_style_color(2)
		if clicked:
			self.login_error = ""
			self.launcher.start(environment=self.login_env)
			imgui.close_current_popup()
		imgui.same_line()
		if look.button("Settings", imgui.ImVec2(width * 0.22, 0)):
			self._open_settings()
		imgui.same_line()
		if look.button("Quit", imgui.ImVec2(-1, 0)):
			hello_imgui.get_runner_params().app_shall_exit = True
		if self.login_error:
			imgui.spacing()
			imgui.push_text_wrap_pos(width)
			imgui.text_colored(RED, f"Not started: {self.login_error}")
			imgui.pop_text_wrap_pos()
		imgui.spacing()
		imgui.separator()
		imgui.push_text_wrap_pos(width)
		imgui.text_colored(GREY, "Start IB Gateway or TWS and log in there, to a paper or live account as chosen here, "
			"with its API enabled. Its host, port and the client id: Settings, Gateway.")
		imgui.pop_text_wrap_pos()
		self._settings_popup()                   # opened from here: nested in this dialog
		imgui.end_popup()

	def _use_source(self, source: str) -> None:
		"""From the login dialog: another data source than Alpaca, from now on (the
		setting), started at once."""
		env = self.login_env
		try:
			settings_mod.save(env, msgspec.structs.replace(settings_mod.load(env), data_source=source))
		except OSError as exc:
			log.warning("data source not saved: %s", exc)
		self.login_error = ""
		self.launcher.start(environment=env, source=source)

	def _switch(self, live: bool) -> bool:
		"""Paper | Live as a sliding switch; returns the new state."""
		h = imgui.get_frame_height()
		w = h * 1.9
		imgui.text_colored(TITLE_TEXT if live else imgui.ImVec4(1, 1, 1, 1), "Paper")
		imgui.same_line()
		pos = imgui.get_cursor_screen_pos()
		if imgui.invisible_button("##environment", imgui.ImVec2(w, h)):
			live = not live
		hovered = imgui.is_item_hovered()
		step = imgui.get_io().delta_time * 8.0
		target = 1.0 if live else 0.0
		self.knob = min(target, self.knob + step) if self.knob < target else max(target, self.knob - step)
		dl = imgui.get_window_draw_list()
		track = LIVE if self.knob > 0.5 else PAPER
		dl.add_rect_filled(pos, imgui.ImVec2(pos.x + w, pos.y + h), imgui.get_color_u32(track), h / 2)
		r = h / 2 - 2.5
		x = pos.x + h / 2 + (w - h) * self.knob
		dl.add_circle_filled(imgui.ImVec2(x, pos.y + h / 2), r + (1 if hovered else 0),
			imgui.get_color_u32(imgui.ImVec4(1, 1, 1, 1)))
		imgui.same_line()
		imgui.text_colored(LIVE_TEXT if live else TITLE_TEXT, "Live")
		return live

	def _ask(self, title: str, text: str, action, choices: list | None = None) -> None:
		"""A question with OK and Cancel; ``choices`` instead of OK: [(button, action)], each its own button."""
		self.confirm = (title, text, choices or [("OK", action)])    # _confirm_popup opens it (in the body's id scope)

	def _confirm_popup(self) -> None:
		if self.confirm is not None and not imgui.is_popup_open("###confirm"):
			imgui.open_popup("###confirm")
		self._center_next()
		title, text, choices = self.confirm or ("", "", [])
		if _begin_dialog(f"{title}###confirm", imgui.WindowFlags_.always_auto_resize):    # the question as its title
			imgui.text_colored(GREY, text)
			labels = [label for label, _action in choices] + ["Cancel"]     # the buttons as wide as the widest, centered
			width = max(90.0, *(imgui.calc_text_size(t).x + 2 * imgui.get_style().frame_padding.x for t in labels))
			buttons = len(labels) * width + (len(labels) - 1) * imgui.get_style().item_spacing.x
			imgui.set_cursor_pos_x(imgui.get_cursor_pos_x() + max(0.0, (imgui.get_content_region_avail().x - buttons) / 2))
			for label, action in choices:
				if look.button(label, (width, 0)):
					if action is not None:
						action()
					self.confirm = None
					imgui.close_current_popup()
				imgui.same_line()
			if look.button("Cancel", (width, 0)) or imgui.is_key_pressed(imgui.Key.escape) or _clicked_outside():
				self.confirm = None
				imgui.close_current_popup()
			imgui.end_popup()

	def _header(self, snap: Snapshot) -> None:
		# paper / live as a bar across the window, the account in it
		live = snap.environment == "live"
		if snap.simulated:                       # no order reaches Alpaca: never the live red
			data = f"{snap.environment} keys for the market data" if snap.provider == "Alpaca" else f"{snap.provider} data"
			live, text = False, f"SIMULATED ACCOUNT   ({data})"
		else:
			text = f"{'LIVE' if live else 'PAPER'} ACCOUNT"
			if snap.account is not None:
				text += f"   {snap.account.account}"
		pos = imgui.get_cursor_screen_pos()
		height = _row_height()
		# the bar, then Settings' gear right of it (in the title bar until 2026-12-17)
		width = imgui.get_content_region_avail().x - height * 1.3 - imgui.get_style().item_spacing.x
		imgui.get_window_draw_list().add_rect_filled(pos, imgui.ImVec2(pos.x + width, pos.y + height),
			imgui.get_color_u32(LIVE if live else PAPER), 3.0)
		size = imgui.calc_text_size(text)
		imgui.get_window_draw_list().add_text(imgui.ImVec2(pos.x + (width - size.x) / 2, pos.y + (height - size.y) / 2),
			imgui.get_color_u32(imgui.ImVec4(1, 1, 1, 1)), text)
		imgui.dummy(imgui.ImVec2(width, height))
		imgui.same_line()
		self._settings_button(height)
		self._update_note()
		if snap.status.text:
			imgui.text_colored(RED, snap.status.text)
		imgui.spacing()
		self._connection_status(snap)

	def _settings_button(self, height: float) -> None:
		"""Settings' gear (About is a tab of the settings): a button ``height`` high."""
		pos = imgui.get_cursor_screen_pos()
		size = imgui.ImVec2(round(height * 1.3), height)
		clicked = imgui.invisible_button("##settings", size)
		hovered = imgui.is_item_hovered()
		dl = imgui.get_window_draw_list()
		dl.add_rect_filled(pos, imgui.ImVec2(pos.x + size.x, pos.y + size.y),
			imgui.get_color_u32(imgui.Col_.button_hovered if hovered else imgui.Col_.button), 3.0)
		_gear(dl, pos.x + size.x / 2, pos.y + size.y / 2, height * 0.27,
			imgui.get_color_u32(imgui.ImVec4(1, 1, 1, 1) if hovered else TITLE_TEXT))
		if hovered:
			imgui.set_tooltip("Settings and About")
		if clicked:
			self._open_settings()

	def _update_note(self) -> None:
		"""A newer version on the website: a line under the account bar (no popup), the download page a click away;
		its x hides it for this run."""
		u = self.updates
		if u.state != updates_mod.AVAILABLE or u.latest == self.update_closed:
			return
		imgui.spacing()
		imgui.align_text_to_frame_padding()
		imgui.text_colored(NEWER, f"Brackfast Gateway {u.latest} is available.")
		imgui.same_line()
		if imgui.small_button("Download page"):
			import webbrowser
			webbrowser.open(updates_mod.DOWNLOAD_PAGE)
		imgui.same_line()
		if imgui.small_button("x##update"):
			self.update_closed = u.latest
		if imgui.is_item_hovered():
			imgui.set_tooltip("Hide until the next start")

	def _updates_section(self, width: float) -> None:
		"""Settings -> About: the update check's result, Check now and the download page (``width``: the pane's)."""
		u = self.updates
		imgui.begin_disabled(u.state == updates_mod.CHECKING)
		if look.button("Check for updates"):
			u.start()
		imgui.end_disabled()
		imgui.same_line()
		if u.state == updates_mod.AVAILABLE:
			if look.button("Download page"):
				import webbrowser
				webbrowser.open(updates_mod.DOWNLOAD_PAGE)
			imgui.same_line()
		imgui.align_text_to_frame_padding()
		color = {updates_mod.AVAILABLE: NEWER, updates_mod.FAILED: YELLOW}.get(u.state, GREY)
		imgui.push_text_wrap_pos(imgui.get_style().window_padding.x + width)     # the pane's right edge
		imgui.text_colored(color, u.text or "Not checked yet in this run.")
		imgui.pop_text_wrap_pos()
		self._check_updates_setting()

	def _check_updates_setting(self) -> None:
		"""Settings -> About: Check for updates at start. Saved at once (Save is off on About): only this setting is
		written to the file, the other tabs' unsaved changes stay unsaved; the form follows, so their Save keeps it."""
		f = self.form
		changed, value = imgui.checkbox("Check for updates at start", f.get("check_updates", True))
		if imgui.is_item_hovered():
			imgui.set_tooltip("Asks the website which version is the newest (nothing about you or your account\n"
				"is sent). A newer one: a line under the account bar.")
		if not changed:
			return
		f["check_updates"] = value
		env = self._environment()
		try:
			s = settings_mod.load(env)
			s.check_updates = value
			settings_mod.save(env, s)
			log.info("check for updates at start: %s (saved)", "on" if value else "off")
		except OSError as exc:
			log.warning("check for updates at start not saved: %s", exc)

	def _connection_status(self, snap: Snapshot) -> None:
		"""Connection Status: one row per connection, green when up, red when down."""
		s = snap.status
		n = len(snap.clients)
		rows = [("Account", ON if s.trading_connected else OFF, "simulated in the gateway")] if snap.simulated else [
			# (with IB its connection to IB Gateway / TWS, 2026-12-17: the row said "Alpaca Trading API")
			("Alpaca Trading API" if snap.provider == "Alpaca" else "IB Gateway / TWS", ON if snap.rest_ok else OFF,
				"connected" if snap.rest_ok else "disconnected"),
			("Trading Stream", ON if s.trading_connected else OFF, "connected" if s.trading_connected
				else "disconnected"),
		]
		rows += [
			# grey while no client has subscribed anything (the stream is not opened then), red when it should run
			("Market Data Stream", ON if s.market_data_connected else OFF if snap.market_symbols else IDLE,
				# the feed (Alpaca's IEX or SIP) in brackets; none with IB: no "()" (2026-12-17)
				("connected" if s.market_data_connected else "disconnected") + (f" ({snap.feed})" if snap.feed else "")),
			("API Server", ON if s.state == "ready" else OFF, f"listening on {snap.address}" if s.state == "ready"
				else s.state),
			("API Client", ON if n else OFF, f"{n} connected" if n else "disconnected"),
		]
		imgui.text("Connection Status")
		flags = imgui.TableFlags_.borders | imgui.TableFlags_.sizing_stretch_same
		if not imgui.begin_table("connections", 2, flags):
			return
		imgui.table_setup_column("Purpose")
		imgui.table_setup_column("Status")
		imgui.table_next_row(imgui.TableRowFlags_.headers)
		for name in ("Purpose", "Status"):
			imgui.table_next_column()
			self._centered(name)
		for purpose, color, status in rows:
			imgui.table_next_row(0, _row_height())
			imgui.table_set_bg_color(imgui.TableBgTarget_.row_bg0, imgui.get_color_u32(color))
			for text in (purpose, status):
				imgui.table_next_column()
				imgui.set_cursor_pos_y(imgui.get_cursor_pos_y() + imgui.get_style().frame_padding.y)
				self._centered(text)
		imgui.end_table()
		_round_corners(look.CORNER_RADIUS)

	@staticmethod
	def _centered(text: str) -> None:
		width = imgui.get_content_region_avail().x
		imgui.set_cursor_pos_x(imgui.get_cursor_pos_x() + max(0.0, (width - imgui.calc_text_size(text).x) / 2))
		imgui.text(text)

	# -- tabs ---------------------------------------------------------------------------

	def _clients(self, snap: Snapshot) -> None:
		"""The connected clients. pad_outer_x and a wider cell padding: the text keeps off the edges."""
		pad = imgui.get_style().cell_padding
		imgui.push_style_var(imgui.StyleVar_.cell_padding, imgui.ImVec2(pad.x + 6, pad.y + 2))
		opened = imgui.begin_table("clients", 3, imgui.TableFlags_.borders_inner_h
			| imgui.TableFlags_.pad_outer_x)
		imgui.pop_style_var()
		if not opened:
			return
		for name in ("Client", "Address", "Connected"):
			imgui.table_setup_column(name)
		imgui.table_headers_row()
		for name, peer, since, _symbols in snap.clients:
			imgui.table_next_row()
			imgui.table_next_column(); imgui.text(name)
			imgui.table_next_column(); imgui.text(peer)
			imgui.table_next_column(); imgui.text(_ny(since, "%m-%d %H:%M:%S"))
		imgui.end_table()

	def _cache(self, snap: Snapshot) -> None:
		"""What the gateway keeps (asked for 2026-12-04; the Bar Cache tab before): a row per source, what of it is kept,
		its size, Clear: the bars per data source (on disk), SEC EDGAR's sectors and earnings reports (on disk), the
		assets' kinds from Nasdaq Trader (in memory). Last the total on disk and Clear All (the bars and SEC EDGAR's)."""
		core = self.launcher.core
		if not snap.bar_cache_on:
			imgui.text_colored(YELLOW, "Keeping bars is off (Settings): history comes from the data source each time.")
		pad = imgui.get_style().cell_padding
		imgui.push_style_var(imgui.StyleVar_.cell_padding, imgui.ImVec2(pad.x + 6, pad.y + 2))
		opened = imgui.begin_table("caches", 4, imgui.TableFlags_.borders_inner_h | imgui.TableFlags_.pad_outer_x)
		imgui.pop_style_var()
		clear_w = imgui.ImVec2(imgui.get_font_size() * 4.5, 0)    # every Clear button as wide as Clear All: aligned
		if opened:
			imgui.table_setup_column("Source", imgui.TableColumnFlags_.width_fixed, imgui.get_font_size() * 7)
			imgui.table_setup_column("Kept", imgui.TableColumnFlags_.width_stretch)
			imgui.table_setup_column("Size", imgui.TableColumnFlags_.width_fixed, imgui.get_font_size() * 4.5)
			imgui.table_setup_column("", imgui.TableColumnFlags_.width_fixed, clear_w.x)
			imgui.table_headers_row()

			def row(source: str, kept: str, size: str, tip: str = "") -> None:
				imgui.table_next_row()
				imgui.table_next_column()
				imgui.align_text_to_frame_padding()
				imgui.text(source)
				imgui.table_next_column()
				imgui.align_text_to_frame_padding()
				imgui.text_wrapped(kept)                # (the window is narrow: a second line)
				if tip and imgui.is_item_hovered():
					imgui.set_tooltip(tip)
				imgui.table_next_column()
				imgui.align_text_to_frame_padding()
				imgui.text_colored(GREY, size) if size == "in memory" else imgui.text(size)
				imgui.table_next_column()

			for source, size, in_use in snap.bar_caches:
				row(source, "Historical bars" + (" (this gateway's)" if in_use else ""), f"{size / 1e6:,.1f} MB",
					snap.bar_cache_folder)
				if look.button(f"Clear##{source}", clear_w):
					self._ask(f"Clear the bars kept of {source}?", "Its bars are removed from the disk; charts ask the "
						"data source for their history again.", lambda s=source: core.call(core.clear_bar_cache, s))
			if not snap.bar_caches:
				row("Bars", "No bars are kept on disk yet.", "")
			if snap.sec is not None:
				companies, reports, size, _busy, file, (read, _total, results), texts = snap.sec
				kept = (f"{companies:,} sectors, {reports:,} reports ({results:,} results)" if companies
					else "Nothing read yet")
				if companies and read < reports:
					kept += f", texts {texts}"
				row("SEC EDGAR", kept, f"{size / 1e6:,.1f} MB", "Sectors and earnings reports, last ten years.\n"
					f"Results: reports whose text was read as one.\n{file}")
				if look.button("Clear##sec", clear_w):
					self._ask("Clear what was read from SEC EDGAR?", "The companies' sectors and earnings reports are "
						"forgotten and read again in the background (some 20 minutes; meanwhile they are missing).",
						lambda: core.call(core.clear_sec))
			if snap.directory is not None:
				count, known, when = snap.directory
				row("Nasdaq Trader", f"{known:,} of {count:,} kinds, {_ny(when, '%m-%d %H:%M')}", "in memory",
					"Kinds of the assets (stock, ETF ...), read every 12 hours.")
			# the total and Clear All (all on disk: the bars and SEC EDGAR's) under the sizes and the Clear buttons
			sec = snap.sec is not None and snap.sec[0] > 0
			if snap.bar_caches or sec:
				total = sum(size for _s, size, _u in snap.bar_caches) + (snap.sec[2] if snap.sec is not None else 0)
				imgui.table_next_row()
				imgui.table_next_column()
				imgui.table_next_column()
				imgui.table_next_column()
				imgui.align_text_to_frame_padding()
				imgui.text(f"{total / 1e6:,.1f} MB")
				if imgui.is_item_hovered():          # the folder is too long for the window
					imgui.set_tooltip(snap.bar_cache_folder)
				imgui.table_next_column()
				if look.button("Clear All", clear_w):
					self._ask("Clear what is kept on disk?", "All: the bars of every data source, and SEC EDGAR's "
						"sectors and earnings reports\n(read again in the background, some 20 minutes). Bars Only: SEC "
						"EDGAR's stay.", None, [
						("Clear All", lambda: (core.call(core.clear_bar_cache), core.call(core.clear_sec))),
						("Bars Only", lambda: core.call(core.clear_bar_cache))])
			imgui.end_table()

	def _log(self, snap: Snapshot) -> None:
		imgui.begin_child("log")
		for ev in snap.events:
			imgui.text_colored(GREY, _ny(ev.ts))
			imgui.same_line()
			text = f"[{ev.client}] {ev.text}" if ev.client else ev.text
			color = LEVEL_COLORS.get(ev.level)
			if color is None:
				imgui.text_unformatted(text)
			else:
				imgui.text_colored(color, text)
		if imgui.get_scroll_y() >= imgui.get_scroll_max_y() - 5:
			imgui.set_scroll_here_y(1.0)
		imgui.end_child()
