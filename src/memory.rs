//! メモリの予算（spec §6）。
//!
//! 大きな表が来ても完走するように、表ごとにおおよそのバイト数を数え、予算を超えたらディスクへ逃がす（スピル）。
//! 予算は実行の初めに1回だけ決める。次のうちいちばん小さいもの（ただし MIN_BUDGET より小さくはしない）:
//! - この PC の物理メモリの半分
//! - 始めたときの空きの 8 割（ほかのアプリが使っている分を避ける）
//! - コンテナ（Linux の cgroup）の上限の半分（コンテナの中では、物理メモリと空きはホスト全体の値になるため）

/// 物理メモリが分からないときに使う量（8 GB）
const FALLBACK_PHYSICAL: u64 = 8 << 30;
/// 予算の最低値（小さすぎると、ディスクへの書き出しが細かくなりすぎて遅くなる）
const MIN_BUDGET: u64 = 256 << 20;

/// メモリの予算と、その決まり方（ディスクへ逃がしたときの統計に添える）
#[derive(Debug, Clone, PartialEq)]
pub struct Budget {
    pub bytes: usize,
    /// 決まり方（例: 「始めたときの空き 4.0 GB の 8 割」）
    pub why: String,
}

impl Budget {
    /// 決まった量の予算（テスト用）
    pub fn fixed(bytes: usize) -> Self {
        Budget { bytes, why: "指定した値".to_string() }
    }

    /// 統計に添える文（例: 「メモリの予算 3.2 GB：始めたときの空き 4.0 GB の 8 割」）
    pub fn note(&self) -> String {
        format!("メモリの予算 {}：{}", show_bytes(self.bytes as u64), self.why)
    }
}

/// バイト数の表示（1 GB 以上は GB、それより小さければ MB、1 MB より小さければ KB。小数1桁）
pub fn show_bytes(n: u64) -> String {
    let n = n as f64;
    if n >= (1u64 << 30) as f64 {
        format!("{:.1} GB", n / (1u64 << 30) as f64)
    } else if n >= (1u64 << 20) as f64 {
        format!("{:.1} MB", n / (1u64 << 20) as f64)
    } else {
        format!("{:.1} KB", n / 1024.0)
    }
}

/// この PC の物理メモリのバイト数（分からなければ None）
pub fn physical_memory() -> Option<u64> {
    imp::physical_memory()
}

/// 今の空きメモリのバイト数（すぐ捨てられるキャッシュを含む。分からなければ None）
pub fn available_memory() -> Option<u64> {
    imp::available_memory()
}

/// コンテナ（Linux の cgroup）のメモリの上限（上限が無い・分からなければ None）
pub fn container_limit() -> Option<u64> {
    imp::container_limit()
}

/// メモリの予算の既定値
pub fn default_budget() -> Budget {
    decide(physical_memory(), available_memory(), container_limit())
}

/// 物理メモリ・空き・コンテナの上限から予算を決める（いちばん小さいもの。最低 MIN_BUDGET）
fn decide(physical: Option<u64>, available: Option<u64>, container: Option<u64>) -> Budget {
    let physical = physical.unwrap_or(FALLBACK_PHYSICAL);
    let mut best = (physical / 2, format!("物理メモリ {} の半分", show_bytes(physical)));
    if let Some(a) = available {
        let b = a / 10 * 8;
        if b < best.0 {
            best = (b, format!("始めたときの空き {} の 8 割", show_bytes(a)));
        }
    }
    if let Some(c) = container
        && c / 2 < best.0
    {
        best = (c / 2, format!("コンテナの上限 {} の半分", show_bytes(c)));
    }
    if best.0 < MIN_BUDGET {
        best = (MIN_BUDGET, format!("{}が {} と小さいため、最低値", best.1, show_bytes(best.0)));
    }
    Budget { bytes: usize::try_from(best.0).unwrap_or(usize::MAX), why: best.1 }
}

#[cfg(windows)]
mod imp {
    /// Windows の MEMORYSTATUSEX
    #[repr(C)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
    }

    fn status() -> Option<MemoryStatusEx> {
        let mut status = MemoryStatusEx {
            length: std::mem::size_of::<MemoryStatusEx>() as u32,
            memory_load: 0,
            total_phys: 0,
            avail_phys: 0,
            total_page_file: 0,
            avail_page_file: 0,
            total_virtual: 0,
            avail_virtual: 0,
            avail_extended_virtual: 0,
        };
        // 安全性: length を設定した MEMORYSTATUSEX を渡し、関数はその中身を書くだけ
        let ok = unsafe { GlobalMemoryStatusEx(&mut status) };
        (ok != 0 && status.total_phys > 0).then_some(status)
    }

    pub fn physical_memory() -> Option<u64> {
        status().map(|s| s.total_phys)
    }

    /// 利用可能なメモリ（スタンバイのキャッシュを含む）
    pub fn available_memory() -> Option<u64> {
        status().map(|s| s.avail_phys).filter(|&a| a > 0)
    }

    /// Windows では cgroup を見ない
    pub fn container_limit() -> Option<u64> {
        None
    }
}

#[cfg(not(windows))]
mod imp {
    /// /proc/meminfo の1項目（kB）をバイトで
    fn meminfo(name: &str) -> Option<u64> {
        let text = std::fs::read_to_string("/proc/meminfo").ok()?;
        let line = text.lines().find(|l| l.starts_with(name))?;
        let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
        Some(kb * 1024)
    }

    /// MemTotal（Linux）
    pub fn physical_memory() -> Option<u64> {
        meminfo("MemTotal:")
    }

    /// MemAvailable（Linux。すぐ捨てられるキャッシュを含む）
    pub fn available_memory() -> Option<u64> {
        meminfo("MemAvailable:")
    }

    /// cgroup のメモリの上限。v2 は memory.max（"max" は上限なし）、v1 は memory.limit_in_bytes（とても大きい値は上限なし）。
    /// 自分の cgroup の場所（/proc/self/cgroup）と、コンテナの中でよく使われる根元の両方を見る
    pub fn container_limit() -> Option<u64> {
        let mut candidates = Vec::new();
        if let Ok(text) = std::fs::read_to_string("/proc/self/cgroup") {
            for line in text.lines() {
                let mut parts = line.splitn(3, ':');
                let (_, controllers, path) = (parts.next(), parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                if controllers.is_empty() {
                    candidates.push(format!("/sys/fs/cgroup{path}/memory.max"));
                } else if controllers.split(',').any(|c| c == "memory") {
                    candidates.push(format!("/sys/fs/cgroup/memory{path}/memory.limit_in_bytes"));
                }
            }
        }
        candidates.push("/sys/fs/cgroup/memory.max".to_string());
        candidates.push("/sys/fs/cgroup/memory/memory.limit_in_bytes".to_string());
        candidates
            .iter()
            .filter_map(|p| std::fs::read_to_string(p).ok())
            .filter_map(|t| t.trim().parse::<u64>().ok())
            // v1 の「上限なし」はとても大きい値（ページの大きさにそろえた i64 の最大値など）
            .filter(|&n| n > 0 && n < (1u64 << 60))
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 物理メモリと空きが読める() {
        let p = physical_memory().expect("物理メモリが読めるはず");
        assert!(p >= 256 << 20, "{p}");
        let a = available_memory().expect("空きが読めるはず");
        assert!(a <= p, "{a} {p}");
        let b = default_budget();
        assert!(b.bytes as u64 <= p / 2 || b.bytes as u64 == MIN_BUDGET, "{b:?}");
    }

    #[test]
    fn 予算はいちばん小さいものになる() {
        const G: u64 = 1 << 30;
        // 空きが多ければ物理メモリの半分
        let b = decide(Some(16 * G), Some(12 * G), None);
        assert_eq!((b.bytes as u64, b.why.as_str()), (8 * G, "物理メモリ 16.0 GB の半分"));
        // 空きが少なければ空きの 8 割
        let b = decide(Some(16 * G), Some(4 * G), None);
        assert_eq!(b.why, "始めたときの空き 4.0 GB の 8 割");
        assert_eq!(b.bytes as u64, 4 * G / 10 * 8);
        // コンテナの上限が小さければ、その半分
        let b = decide(Some(64 * G), Some(60 * G), Some(4 * G));
        assert_eq!((b.bytes as u64, b.why.as_str()), (2 * G, "コンテナの上限 4.0 GB の半分"));
        // 最低値
        let b = decide(Some(16 * G), Some(100 << 20), None);
        assert_eq!(b.bytes as u64, MIN_BUDGET);
        assert_eq!(b.why, "始めたときの空き 100.0 MB の 8 割が 80.0 MB と小さいため、最低値");
        // 分からなければ 8 GB とみなす
        assert_eq!(decide(None, None, None).bytes as u64, 4 * G);
        assert_eq!(Budget { bytes: (3 * G + G / 5) as usize, why: "x".into() }.note(), "メモリの予算 3.2 GB：x");
    }
}
