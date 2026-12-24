//! Safe, opt-in, reversible Windows user-level (`HKCU`) system proxy & autostart manager.
//!
//! Safety guarantees:
//! - NEVER modifies system routes, DNS, firewall rules, drivers, or HKLM.
//! - NEVER enables itself silently — user must opt in explicitly.
//! - Saves an exact backup snapshot (`proxy_backup.json`) BEFORE modifying
//!   `HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`.
//! - Restores the exact original values on Stop, Quit, Ctrl-C, logoff/shutdown,
//!   and crash recovery on next startup.
//! - Calls `InternetSetOptionW` so Chrome, Edge, Windows Store, and WinINET apps
//!   pick up changes immediately without restarting.

use crate::error::{LoomError, LoomResult};
use crate::settings::{json_esc, json_unesc};
use std::fs;
use std::path::PathBuf;

pub const DEFAULT_PROXY_BYPASS: &str = "<local>;localhost;127.*;10.*;172.16.*;172.17.*;172.18.*;172.19.*;172.20.*;172.21.*;172.22.*;172.23.*;172.24.*;172.25.*;172.26.*;172.27.*;172.28.*;172.29.*;172.30.*;172.31.*;192.168.*";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyBackup {
    pub had_proxy_enable: bool,
    pub proxy_enable: u32,
    pub proxy_server: Option<String>,
    pub proxy_override: Option<String>,
    pub applied_server: String,
}

impl ProxyBackup {
    pub fn to_json(&self) -> String {
        let srv = self
            .proxy_server
            .as_deref()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .unwrap_or_else(|| "null".into());
        let ovr = self
            .proxy_override
            .as_deref()
            .map(|s| format!("\"{}\"", json_esc(s)))
            .unwrap_or_else(|| "null".into());
        format!(
            "{{\n  \"had_proxy_enable\": {},\n  \"proxy_enable\": {},\n  \"proxy_server\": {srv},\n  \"proxy_override\": {ovr},\n  \"applied_server\": \"{}\"\n}}\n",
            self.had_proxy_enable,
            self.proxy_enable,
            json_esc(&self.applied_server)
        )
    }

    pub fn from_json(text: &str) -> Option<Self> {
        let had_proxy_enable = find_bool(text, "had_proxy_enable")?;
        let proxy_enable = find_u32(text, "proxy_enable")?;
        let proxy_server = find_opt_str(text, "proxy_server");
        let proxy_override = find_opt_str(text, "proxy_override");
        let applied_server = find_opt_str(text, "applied_server")?;
        Some(Self {
            had_proxy_enable,
            proxy_enable,
            proxy_server,
            proxy_override,
            applied_server,
        })
    }
}

pub fn backup_path() -> PathBuf {
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        return PathBuf::from(local)
            .join("TemporalLoom")
            .join("proxy_backup.json");
    }
    PathBuf::from("temporal_loom_proxy_backup.json")
}

#[cfg(windows)]
mod win {
    use super::*;
    use std::ffi::OsStr;
    use std::os::windows::ffi::OsStrExt;
    use std::ptr;

    const HKEY_CURRENT_USER: isize = -2147483647; // 0x80000001
    const KEY_READ: u32 = 0x20019;
    const KEY_WRITE: u32 = 0x20006;
    const REG_SZ: u32 = 1;
    const REG_DWORD: u32 = 4;
    const ERROR_SUCCESS: i32 = 0;

    const INTERNET_OPTION_REFRESH: u32 = 37;
    const INTERNET_OPTION_SETTINGS_CHANGED: u32 = 39;

    const INET_SUBKEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Internet Settings";
    const RUN_SUBKEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
    const RUN_VALUE: &str = "TemporalLoom";

    #[link(name = "advapi32")]
    unsafe extern "system" {
        fn RegOpenKeyExW(
            hkey: isize,
            subkey: *const u16,
            options: u32,
            sam: u32,
            result: *mut isize,
        ) -> i32;
        fn RegCloseKey(hkey: isize) -> i32;
        fn RegQueryValueExW(
            hkey: isize,
            name: *const u16,
            reserved: *mut u32,
            vtype: *mut u32,
            data: *mut u8,
            data_len: *mut u32,
        ) -> i32;
        fn RegSetValueExW(
            hkey: isize,
            name: *const u16,
            reserved: u32,
            vtype: u32,
            data: *const u8,
            data_len: u32,
        ) -> i32;
        fn RegDeleteValueW(hkey: isize, name: *const u16) -> i32;
    }

    #[link(name = "wininet")]
    unsafe extern "system" {
        fn InternetSetOptionW(
            hinternet: *mut std::ffi::c_void,
            option: u32,
            buffer: *mut std::ffi::c_void,
            buffer_len: u32,
        ) -> i32;
    }

    fn wide(s: &str) -> Vec<u16> {
        OsStr::new(s).encode_wide().chain(Some(0)).collect()
    }

    fn open_key(subkey: &str, sam: u32) -> LoomResult<isize> {
        let mut hkey: isize = 0;
        let sub = wide(subkey);
        let rc = unsafe { RegOpenKeyExW(HKEY_CURRENT_USER, sub.as_ptr(), 0, sam, &mut hkey) };
        if rc != ERROR_SUCCESS {
            return Err(LoomError::Io(std::io::Error::from_raw_os_error(rc)));
        }
        Ok(hkey)
    }

    fn query_dword(hkey: isize, name: &str) -> Option<u32> {
        let n = wide(name);
        let mut vtype = 0u32;
        let mut val = 0u32;
        let mut len = 4u32;
        let rc = unsafe {
            RegQueryValueExW(
                hkey,
                n.as_ptr(),
                ptr::null_mut(),
                &mut vtype,
                (&mut val as *mut u32).cast::<u8>(),
                &mut len,
            )
        };
        if rc == ERROR_SUCCESS && vtype == REG_DWORD {
            Some(val)
        } else {
            None
        }
    }

    fn query_sz(hkey: isize, name: &str) -> Option<String> {
        let n = wide(name);
        let mut vtype = 0u32;
        let mut len = 0u32;
        let rc = unsafe {
            RegQueryValueExW(
                hkey,
                n.as_ptr(),
                ptr::null_mut(),
                &mut vtype,
                ptr::null_mut(),
                &mut len,
            )
        };
        if rc != ERROR_SUCCESS || vtype != REG_SZ || len == 0 {
            return None;
        }
        let mut buf = vec![0u16; (len as usize + 1) / 2];
        let rc = unsafe {
            RegQueryValueExW(
                hkey,
                n.as_ptr(),
                ptr::null_mut(),
                &mut vtype,
                buf.as_mut_ptr().cast::<u8>(),
                &mut len,
            )
        };
        if rc != ERROR_SUCCESS {
            return None;
        }
        let end = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
        Some(String::from_utf16_lossy(&buf[..end]))
    }

    fn set_dword(hkey: isize, name: &str, val: u32) -> LoomResult<()> {
        let n = wide(name);
        let rc = unsafe {
            RegSetValueExW(
                hkey,
                n.as_ptr(),
                0,
                REG_DWORD,
                (&val as *const u32).cast::<u8>(),
                4,
            )
        };
        if rc != ERROR_SUCCESS {
            return Err(LoomError::Io(std::io::Error::from_raw_os_error(rc)));
        }
        Ok(())
    }

    fn set_sz(hkey: isize, name: &str, val: &str) -> LoomResult<()> {
        let n = wide(name);
        let w = wide(val);
        let rc = unsafe {
            RegSetValueExW(
                hkey,
                n.as_ptr(),
                0,
                REG_SZ,
                w.as_ptr().cast::<u8>(),
                (w.len() * 2) as u32,
            )
        };
        if rc != ERROR_SUCCESS {
            return Err(LoomError::Io(std::io::Error::from_raw_os_error(rc)));
        }
        Ok(())
    }

    fn delete_val(hkey: isize, name: &str) {
        let n = wide(name);
        unsafe {
            let _ = RegDeleteValueW(hkey, n.as_ptr());
        }
    }

    fn notify_wininet() {
        unsafe {
            let _ = InternetSetOptionW(
                ptr::null_mut(),
                INTERNET_OPTION_SETTINGS_CHANGED,
                ptr::null_mut(),
                0,
            );
            let _ =
                InternetSetOptionW(ptr::null_mut(), INTERNET_OPTION_REFRESH, ptr::null_mut(), 0);
        }
    }

    pub fn current_proxy_server() -> Option<(bool, Option<String>)> {
        let hkey = open_key(INET_SUBKEY, KEY_READ).ok()?;
        let en = query_dword(hkey, "ProxyEnable").unwrap_or(0) != 0;
        let srv = query_sz(hkey, "ProxyServer");
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        Some((en, srv))
    }

    pub fn apply_system_proxy(http_addr: &str) -> LoomResult<()> {
        let bp = backup_path();
        if !bp.exists() {
            let hkey = open_key(INET_SUBKEY, KEY_READ)?;
            let raw_en = query_dword(hkey, "ProxyEnable");
            let backup = ProxyBackup {
                had_proxy_enable: raw_en.is_some(),
                proxy_enable: raw_en.unwrap_or(0),
                proxy_server: query_sz(hkey, "ProxyServer"),
                proxy_override: query_sz(hkey, "ProxyOverride"),
                applied_server: http_addr.to_string(),
            };
            unsafe {
                let _ = RegCloseKey(hkey);
            }
            if let Some(parent) = bp.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            fs::write(&bp, backup.to_json())?;
        }

        let hkey = open_key(INET_SUBKEY, KEY_WRITE)?;
        let res: LoomResult<()> = (|| {
            set_sz(hkey, "ProxyServer", http_addr)?;
            set_sz(hkey, "ProxyOverride", DEFAULT_PROXY_BYPASS)?;
            set_dword(hkey, "ProxyEnable", 1)?;
            Ok(())
        })();
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        res?;
        notify_wininet();
        Ok(())
    }

    pub fn restore_system_proxy() -> LoomResult<bool> {
        let bp = backup_path();
        if !bp.exists() {
            return Ok(false);
        }
        let text = fs::read_to_string(&bp).unwrap_or_default();
        let Some(backup) = ProxyBackup::from_json(&text) else {
            let _ = fs::remove_file(&bp);
            return Ok(false);
        };

        let hkey = open_key(INET_SUBKEY, KEY_WRITE)?;
        if backup.had_proxy_enable {
            let _ = set_dword(hkey, "ProxyEnable", backup.proxy_enable);
        } else {
            let _ = set_dword(hkey, "ProxyEnable", 0);
        }
        match &backup.proxy_server {
            Some(s) => {
                let _ = set_sz(hkey, "ProxyServer", s);
            }
            None => delete_val(hkey, "ProxyServer"),
        }
        match &backup.proxy_override {
            Some(s) => {
                let _ = set_sz(hkey, "ProxyOverride", s);
            }
            None => delete_val(hkey, "ProxyOverride"),
        }
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        let _ = fs::remove_file(&bp);
        notify_wininet();
        Ok(true)
    }

    pub fn is_system_proxy_active_for(http_addr: &str) -> bool {
        match current_proxy_server() {
            Some((true, Some(srv))) => srv.eq_ignore_ascii_case(http_addr),
            _ => false,
        }
    }

    pub fn is_autostart_enabled() -> bool {
        let Ok(hkey) = open_key(RUN_SUBKEY, KEY_READ) else {
            return false;
        };
        let present = query_sz(hkey, RUN_VALUE).is_some();
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        present
    }

    pub fn set_autostart_enabled(enabled: bool) -> LoomResult<()> {
        let hkey = open_key(RUN_SUBKEY, KEY_WRITE)?;
        let res = if enabled {
            let exe = std::env::current_exe().map_err(LoomError::Io)?;
            let cmd = format!("\"{}\" tray", exe.to_string_lossy());
            set_sz(hkey, RUN_VALUE, &cmd)
        } else {
            delete_val(hkey, RUN_VALUE);
            Ok(())
        };
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        res
    }
}

#[cfg(not(windows))]
mod win {
    use super::*;
    pub fn apply_system_proxy(_http_addr: &str) -> LoomResult<()> {
        Err(LoomError::Config(
            "Windows system proxy management is only available on Windows.".into(),
        ))
    }
    pub fn restore_system_proxy() -> LoomResult<bool> {
        Ok(false)
    }
    pub fn is_system_proxy_active_for(_http_addr: &str) -> bool {
        false
    }
    pub fn is_autostart_enabled() -> bool {
        false
    }
    pub fn set_autostart_enabled(_enabled: bool) -> LoomResult<()> {
        Ok(())
    }
}

pub use win::{
    apply_system_proxy, is_autostart_enabled, is_system_proxy_active_for, restore_system_proxy,
    set_autostart_enabled,
};

/// Called on startup to restore Windows proxy settings if a previous Temporal Loom
/// session crashed or was terminated abruptly while managing the system proxy.
pub fn recover_stale_proxy_if_needed() -> bool {
    let bp = backup_path();
    if !bp.exists() {
        return false;
    }
    restore_system_proxy().unwrap_or(false)
}

fn find_val<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let pos = text.find(&needle)? + needle.len();
    Some(text[pos..].trim_start().strip_prefix(':')?.trim_start())
}

fn find_bool(text: &str, key: &str) -> Option<bool> {
    let v = find_val(text, key)?;
    if v.starts_with("true") {
        Some(true)
    } else if v.starts_with("false") {
        Some(false)
    } else {
        None
    }
}

fn find_u32(text: &str, key: &str) -> Option<u32> {
    let v = find_val(text, key)?;
    let digits: String = v.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse::<u32>().ok()
}

fn find_opt_str(text: &str, key: &str) -> Option<String> {
    let v = find_val(text, key)?;
    if v.starts_with("null") {
        return None;
    }
    let inner = v.strip_prefix('"')?;
    let mut out = String::new();
    let mut esc = false;
    for ch in inner.chars() {
        if esc {
            out.push('\\');
            out.push(ch);
            esc = false;
        } else if ch == '\\' {
            esc = true;
        } else if ch == '"' {
            return Some(json_unesc(&out));
        } else {
            out.push(ch);
        }
    }
    None
}
