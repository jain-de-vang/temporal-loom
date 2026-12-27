//! Lightweight native Windows 11 system-tray host (zero external GUI crates).
//!
//! - Starts minimized in the Windows notification area (hides the console window in tray mode).
//! - Left-click opens the compact popup (`http://127.0.0.1:<port>/popup`).
//! - Right-click opens a native Windows context menu (Open Popup, Advanced Dashboard,
//!   Start/Stop Proxy, Manage Windows System Proxy, Mode selector, Quit).
//! - Automatically restores Windows user proxy settings on Quit and Windows logoff/shutdown.

use crate::error::LoomResult;
use crate::gui::{AppState, launch_app_window, launch_popup_window, run_desktop_server};
use crate::net::sys_proxy::restore_system_proxy;
use crate::proxy::ProxyMode;
use std::sync::Arc;
use tokio::sync::watch;

#[cfg(windows)]
#[allow(clippy::upper_case_acronyms)]
mod win {
    use super::*;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::ptr;
    use std::sync::OnceLock;

    const WM_DESTROY: u32 = 0x0002;
    const WM_COMMAND: u32 = 0x0111;
    const WM_QUERYENDSESSION: u32 = 0x0011;
    const WM_ENDSESSION: u32 = 0x0016;
    const WM_LBUTTONUP: isize = 0x0202;
    const WM_RBUTTONUP: isize = 0x0205;
    const WM_APP_TRAY: u32 = 0x8001;
    const WM_USER_QUIT: u32 = 0x8002;

    const NIM_ADD: u32 = 0;
    const NIM_DELETE: u32 = 2;
    const NIF_MESSAGE: u32 = 0x01;
    const NIF_ICON: u32 = 0x02;
    const NIF_TIP: u32 = 0x04;

    const MF_STRING: u32 = 0x0000;
    const MF_CHECKED: u32 = 0x0008;
    const MF_SEPARATOR: u32 = 0x0800;
    const TPM_RIGHTBUTTON: u32 = 0x0002;
    const TPM_BOTTOMALIGN: u32 = 0x0020;

    const SW_HIDE: i32 = 0;
    const CW_USEDEFAULT: i32 = -2147483648;
    const HWND_MESSAGE: isize = -3;

    const ID_OPEN_POPUP: usize = 1001;
    const ID_OPEN_DASH: usize = 1002;
    const ID_TOGGLE_PROXY: usize = 1003;
    const ID_TOGGLE_SYS_PROXY: usize = 1004;
    const ID_MODE_BALANCED: usize = 1010;
    const ID_MODE_GAMING: usize = 1011;
    const ID_MODE_FAILOVER: usize = 1012;
    const ID_QUIT: usize = 1099;

    #[repr(C)]
    struct WNDCLASSW {
        style: u32,
        lpfn_wnd_proc: Option<unsafe extern "system" fn(isize, u32, usize, isize) -> isize>,
        cb_cls_extra: i32,
        cb_wnd_extra: i32,
        h_instance: isize,
        h_icon: isize,
        h_cursor: isize,
        hbr_background: isize,
        lpsz_menu_name: *const u16,
        lpsz_class_name: *const u16,
    }

    #[repr(C)]
    struct MSG {
        hwnd: isize,
        message: u32,
        w_param: usize,
        l_param: isize,
        time: u32,
        pt_x: i32,
        pt_y: i32,
    }

    #[repr(C)]
    struct POINT {
        x: i32,
        y: i32,
    }

    #[repr(C)]
    struct NOTIFYICONDATAW {
        cb_size: u32,
        h_wnd: isize,
        u_id: u32,
        u_flags: u32,
        u_callback_message: u32,
        h_icon: isize,
        sz_tip: [u16; 128],
        dw_state: u32,
        dw_state_mask: u32,
        sz_info: [u16; 256],
        u_timeout_or_version: u32,
        sz_info_title: [u16; 64],
        dw_info_flags: u32,
        guid_item: [u8; 16],
        h_balloon_icon: isize,
    }

    #[repr(C)]
    struct ICONINFO {
        f_icon: i32,
        x_hotspot: u32,
        y_hotspot: u32,
        hbm_mask: isize,
        hbm_color: isize,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetModuleHandleW(name: *const u16) -> isize;
        fn GetConsoleWindow() -> isize;
        fn CreateMutexW(
            attrs: *mut std::ffi::c_void,
            initial_owner: i32,
            name: *const u16,
        ) -> isize;
        fn GetLastError() -> u32;
        fn CloseHandle(handle: isize) -> i32;
    }

    pub struct SingleInstanceGuard(isize);

    impl Drop for SingleInstanceGuard {
        fn drop(&mut self) {
            if self.0 != 0 {
                unsafe {
                    let _ = CloseHandle(self.0);
                }
            }
        }
    }

    pub fn try_acquire_single_instance() -> Option<SingleInstanceGuard> {
        const ERROR_ALREADY_EXISTS: u32 = 183;
        let name = wide("Local\\TemporalLoomTraySingleInstance");
        let handle = unsafe { CreateMutexW(ptr::null_mut(), 0, name.as_ptr()) };
        if handle == 0 {
            return Some(SingleInstanceGuard(0));
        }
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            unsafe {
                let _ = CloseHandle(handle);
            }
            return None;
        }
        Some(SingleInstanceGuard(handle))
    }

    #[link(name = "user32")]
    unsafe extern "system" {
        fn RegisterClassW(wc: *const WNDCLASSW) -> u16;
        fn CreateWindowExW(
            ex_style: u32,
            class_name: *const u16,
            window_name: *const u16,
            style: u32,
            x: i32,
            y: i32,
            width: i32,
            height: i32,
            parent: isize,
            menu: isize,
            instance: isize,
            param: *mut std::ffi::c_void,
        ) -> isize;
        fn DefWindowProcW(hwnd: isize, msg: u32, wparam: usize, lparam: isize) -> isize;
        fn GetMessageW(msg: *mut MSG, hwnd: isize, min: u32, max: u32) -> i32;
        fn TranslateMessage(msg: *const MSG) -> i32;
        fn DispatchMessageW(msg: *const MSG) -> isize;
        fn PostMessageW(hwnd: isize, msg: u32, wparam: usize, lparam: isize) -> i32;
        fn PostQuitMessage(exit_code: i32);
        fn ShowWindow(hwnd: isize, cmd_show: i32) -> i32;
        fn CreatePopupMenu() -> isize;
        fn AppendMenuW(hmenu: isize, flags: u32, id: usize, text: *const u16) -> i32;
        fn TrackPopupMenu(
            hmenu: isize,
            flags: u32,
            x: i32,
            y: i32,
            reserved: i32,
            hwnd: isize,
            rect: *const std::ffi::c_void,
        ) -> i32;
        fn DestroyMenu(hmenu: isize) -> i32;
        fn SetForegroundWindow(hwnd: isize) -> i32;
        fn GetCursorPos(pt: *mut POINT) -> i32;
        fn CreateIconIndirect(info: *const ICONINFO) -> isize;
        fn DestroyIcon(hicon: isize) -> i32;
    }

    #[link(name = "gdi32")]
    unsafe extern "system" {
        fn CreateBitmap(
            width: i32,
            height: i32,
            planes: u32,
            bit_count: u32,
            bits: *const u8,
        ) -> isize;
        fn DeleteObject(obj: isize) -> i32;
    }

    #[link(name = "shell32")]
    unsafe extern "system" {
        fn Shell_NotifyIconW(message: u32, data: *const NOTIFYICONDATAW) -> i32;
    }

    struct TrayContext {
        state: AppState,
        rt_handle: tokio::runtime::Handle,
        base_url: String,
        cancel_tx: watch::Sender<bool>,
    }

    static TRAY_CTX: OnceLock<Arc<TrayContext>> = OnceLock::new();
    static TRAY_HWND: OnceLock<isize> = OnceLock::new();

    fn wide(s: &str) -> Vec<u16> {
        OsStr::new(s).encode_wide().chain(Some(0)).collect()
    }

    fn copy_tip(buf: &mut [u16; 128], tip: &str) {
        let encoded: Vec<u16> = OsStr::new(tip).encode_wide().collect();
        let n = encoded.len().min(127);
        buf[..n].copy_from_slice(&encoded[..n]);
        buf[n] = 0;
    }

    /// Creates a crisp 16×16 blue/teal dual-bar icon programmatically (zero `.ico` asset files).
    fn create_app_icon() -> isize {
        let w = 16i32;
        let h = 16i32;
        let mut pixels = vec![0u8; (w * h * 4) as usize]; // BGRA
        for y in 0..h {
            for x in 0..w {
                let idx = ((y * w + x) * 4) as usize;
                // Rounded dark badge background
                let edge = (x == 0 || x == 15) && (y == 0 || y == 15);
                if edge {
                    continue;
                }
                let mut b = 34u8;
                let mut g = 22u8;
                let mut r = 13u8;
                let a = 255u8;
                // Two rising multi-WAN link bars
                if (3..=6).contains(&x) && (5..=12).contains(&y) {
                    r = 77;
                    g = 163;
                    b = 255;
                } else if (9..=12).contains(&x) && (3..=12).contains(&y) {
                    r = 45;
                    g = 212;
                    b = 191;
                }
                // Status dot top-left
                if (1..=3).contains(&x) && (1..=3).contains(&y) {
                    r = 34;
                    g = 197;
                    b = 94;
                }
                pixels[idx] = b;
                pixels[idx + 1] = g;
                pixels[idx + 2] = r;
                pixels[idx + 3] = a;
            }
        }
        let mask = vec![0u8; (w * h / 8) as usize];
        unsafe {
            let color = CreateBitmap(w, h, 1, 32, pixels.as_ptr());
            let mask_bmp = CreateBitmap(w, h, 1, 1, mask.as_ptr());
            let info = ICONINFO {
                f_icon: 1,
                x_hotspot: 0,
                y_hotspot: 0,
                hbm_mask: mask_bmp,
                hbm_color: color,
            };
            let icon = CreateIconIndirect(&info);
            let _ = DeleteObject(color);
            let _ = DeleteObject(mask_bmp);
            icon
        }
    }

    fn show_context_menu(hwnd: isize, ctx: &TrayContext) {
        let running = ctx.state.is_proxy_running();
        let sys_on = ctx.state.is_system_proxy_active();
        let mode = ctx.state.operating_mode();
        unsafe {
            let menu = CreatePopupMenu();
            if menu == 0 {
                return;
            }
            let append = |flags: u32, id: usize, label: &str| {
                let w = wide(label);
                let _ = AppendMenuW(menu, flags, id, w.as_ptr());
            };
            append(MF_STRING, ID_OPEN_POPUP, "Open Temporal Loom");
            append(MF_STRING, ID_OPEN_DASH, "Open Advanced Dashboard");
            let _ = AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null());
            append(
                MF_STRING | if running { MF_CHECKED } else { 0 },
                ID_TOGGLE_PROXY,
                if running {
                    "Stop Multi-WAN Proxy"
                } else {
                    "Start Multi-WAN Proxy"
                },
            );
            append(
                MF_STRING | if sys_on { MF_CHECKED } else { 0 },
                ID_TOGGLE_SYS_PROXY,
                "Manage Windows System Proxy",
            );
            let _ = AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null());
            append(
                MF_STRING | if mode == "balanced" { MF_CHECKED } else { 0 },
                ID_MODE_BALANCED,
                "Mode: Balanced (Multi-WAN)",
            );
            append(
                MF_STRING | if mode == "gaming" { MF_CHECKED } else { 0 },
                ID_MODE_GAMING,
                "Mode: Gaming (Low Latency)",
            );
            append(
                MF_STRING | if mode == "failover" { MF_CHECKED } else { 0 },
                ID_MODE_FAILOVER,
                "Mode: Failover Priority",
            );
            let _ = AppendMenuW(menu, MF_SEPARATOR, 0, ptr::null());
            append(MF_STRING, ID_QUIT, "Quit (Restores Windows Proxy)");

            let mut pt = POINT { x: 0, y: 0 };
            let _ = GetCursorPos(&mut pt);
            let _ = SetForegroundWindow(hwnd);
            let _ = TrackPopupMenu(
                menu,
                TPM_RIGHTBUTTON | TPM_BOTTOMALIGN,
                pt.x,
                pt.y,
                0,
                hwnd,
                ptr::null(),
            );
            let _ = DestroyMenu(menu);
        }
    }

    unsafe extern "system" fn wnd_proc(
        hwnd: isize,
        msg: u32,
        wparam: usize,
        lparam: isize,
    ) -> isize {
        match msg {
            WM_APP_TRAY => {
                if let Some(ctx) = TRAY_CTX.get() {
                    if lparam == WM_LBUTTONUP {
                        launch_popup_window(&format!("{}popup", ctx.base_url));
                        return 0;
                    } else if lparam == WM_RBUTTONUP {
                        show_context_menu(hwnd, ctx);
                        return 0;
                    }
                }
                0
            }
            WM_COMMAND => {
                let id = wparam & 0xFFFF;
                if let Some(ctx) = TRAY_CTX.get() {
                    match id {
                        ID_OPEN_POPUP => launch_popup_window(&format!("{}popup", ctx.base_url)),
                        ID_OPEN_DASH => launch_app_window(&ctx.base_url),
                        ID_TOGGLE_PROXY => {
                            let st = ctx.state.clone();
                            ctx.rt_handle.spawn(async move {
                                let _ = st.toggle_proxy();
                            });
                        }
                        ID_TOGGLE_SYS_PROXY => {
                            let st = ctx.state.clone();
                            let enable = !st.is_system_proxy_active();
                            ctx.rt_handle.spawn(async move {
                                let _ = st.set_system_proxy_enabled(enable).await;
                            });
                        }
                        ID_MODE_BALANCED => ctx.state.set_operating_mode(ProxyMode::Balanced),
                        ID_MODE_GAMING => ctx.state.set_operating_mode(ProxyMode::Gaming),
                        ID_MODE_FAILOVER => ctx.state.set_operating_mode(ProxyMode::Failover),
                        ID_QUIT => {
                            let _ = restore_system_proxy();
                            let _ = ctx.cancel_tx.send(true);
                            unsafe { PostQuitMessage(0) };
                        }
                        _ => {}
                    }
                }
                0
            }
            WM_QUERYENDSESSION | WM_ENDSESSION => {
                let _ = restore_system_proxy();
                1
            }
            WM_USER_QUIT | WM_DESTROY => {
                let _ = restore_system_proxy();
                unsafe { PostQuitMessage(0) };
                0
            }
            _ => unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
        }
    }

    pub fn run_tray_loop(
        state: AppState,
        rt_handle: tokio::runtime::Handle,
        base_url: String,
        cancel_tx: watch::Sender<bool>,
        mut cancel_rx: watch::Receiver<bool>,
        hide_console: bool,
    ) -> LoomResult<()> {
        if hide_console {
            unsafe {
                let con = GetConsoleWindow();
                if con != 0 {
                    let _ = ShowWindow(con, SW_HIDE);
                }
            }
        }

        let _ = TRAY_CTX.set(Arc::new(TrayContext {
            state,
            rt_handle: rt_handle.clone(),
            base_url,
            cancel_tx,
        }));

        let class_name = wide("TemporalLoomTrayClass");
        let title = wide("Temporal Loom Tray");
        unsafe {
            let hinst = GetModuleHandleW(ptr::null());
            let wc = WNDCLASSW {
                style: 0,
                lpfn_wnd_proc: Some(wnd_proc),
                cb_cls_extra: 0,
                cb_wnd_extra: 0,
                h_instance: hinst,
                h_icon: 0,
                h_cursor: 0,
                hbr_background: 0,
                lpsz_menu_name: ptr::null(),
                lpsz_class_name: class_name.as_ptr(),
            };
            let _ = RegisterClassW(&wc);
            let hwnd = CreateWindowExW(
                0,
                class_name.as_ptr(),
                title.as_ptr(),
                0,
                CW_USEDEFAULT,
                CW_USEDEFAULT,
                0,
                0,
                HWND_MESSAGE,
                0,
                hinst,
                ptr::null_mut(),
            );
            let _ = TRAY_HWND.set(hwnd);
            let icon = create_app_icon();
            let mut nid = std::mem::zeroed::<NOTIFYICONDATAW>();
            nid.cb_size = std::mem::size_of::<NOTIFYICONDATAW>() as u32;
            nid.h_wnd = hwnd;
            nid.u_id = 1;
            nid.u_flags = NIF_MESSAGE | NIF_ICON | NIF_TIP;
            nid.u_callback_message = WM_APP_TRAY;
            nid.h_icon = icon;
            copy_tip(&mut nid.sz_tip, "Temporal Loom — Multi-WAN Manager");
            let _ = Shell_NotifyIconW(NIM_ADD, &nid);

            // Bridge Ctrl-C / external cancel signal to close the Win32 message loop cleanly.
            rt_handle.spawn(async move {
                loop {
                    if *cancel_rx.borrow() {
                        if let Some(&h) = TRAY_HWND.get() {
                            PostMessageW(h, WM_USER_QUIT, 0, 0);
                        }
                        break;
                    }
                    if cancel_rx.changed().await.is_err() {
                        break;
                    }
                }
            });

            let mut msg = std::mem::zeroed::<MSG>();
            while GetMessageW(&mut msg, 0, 0, 0) > 0 {
                let _ = TranslateMessage(&msg);
                let _ = DispatchMessageW(&msg);
            }
            let _ = Shell_NotifyIconW(NIM_DELETE, &nid);
            if icon != 0 {
                let _ = DestroyIcon(icon);
            }
        }
        let _ = restore_system_proxy();
        Ok(())
    }
}

#[cfg(windows)]
pub async fn run_tray_app(
    preferred_port: u16,
    hide_console: bool,
    open_popup_on_start: bool,
    cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
) -> LoomResult<()> {
    // Prevent duplicate background tray/proxy instances on the default port.
    let _instance_guard = if preferred_port == 47320 {
        match win::try_acquire_single_instance() {
            Some(g) => Some(g),
            None => {
                eprintln!("Temporal Loom is already running in the system tray.");
                return Ok(());
            }
        }
    } else {
        None
    };
    let (state, base_url, server_handle) =
        run_desktop_server(preferred_port, cancel_rx.clone()).await?;
    if open_popup_on_start {
        launch_popup_window(&format!("{base_url}popup"));
    }
    let rt_handle = tokio::runtime::Handle::current();
    let res = tokio::task::spawn_blocking(move || {
        win::run_tray_loop(
            state,
            rt_handle,
            base_url,
            cancel_tx,
            cancel_rx,
            hide_console,
        )
    })
    .await;
    let _ = server_handle.await;
    match res {
        Ok(r) => r,
        Err(e) => Err(crate::error::LoomError::Network(format!("Tray error: {e}"))),
    }
}

#[cfg(not(windows))]
pub async fn run_tray_app(
    preferred_port: u16,
    _hide_console: bool,
    open_popup_on_start: bool,
    _cancel_tx: watch::Sender<bool>,
    cancel_rx: watch::Receiver<bool>,
) -> LoomResult<()> {
    crate::gui::run_desktop_app(preferred_port, open_popup_on_start, cancel_rx).await
}
