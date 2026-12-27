fn main() {
    // アイコンの絵を替えたら、実行ファイルに入れ直す（これが無いと、絵を替えても前のアイコンのままになる）
    println!("cargo:rerun-if-changed=icons");
    tauri_build::build()
}
