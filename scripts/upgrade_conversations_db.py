"""
统一消息模型数据库升级与历史会话清理脚本
Usage:
    python scripts/upgrade_conversations_db.py [--mode clean|alter] [--data-dir <path>]

模式说明：
    1. clean（默认推荐）：
       - 备份现有的 conversations.db 及 messages/ 目录至 _backup_<timestamp>
       - 使用最新标准 _SCHEMA 重新初始化全新的空 conversations.db
       - 清空已备份的旧 messages/ 目录（避免因旧 UniMessage 无法解码报错）
       - 清理 agent_runtime.db 中对旧会话的悬挂绑定，重置未终态任务
       - 前端视觉聊天气泡（chat_bubbles.db）不受任何影响，历史对话展示完整保留

    2. alter（仅表结构补丁模式）：
       - 对现有 conversations.db 执行 ALTER TABLE 增补缺失列
       - 保留现有数据（注意：由于历史消息为旧 UniMessage 格式，新引擎无法反序列化旧消息）
"""

import argparse
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

# 最新标准表结构
_SCHEMA = """
CREATE TABLE IF NOT EXISTS conversations (
 id TEXT PRIMARY KEY, task_id TEXT NOT NULL, thread_id TEXT NOT NULL,
 agent_id TEXT NOT NULL, agent_instance_id TEXT NOT NULL
 );
CREATE INDEX IF NOT EXISTS idx_conv_task ON conversations(task_id);
CREATE INDEX IF NOT EXISTS idx_conv_thread ON conversations(thread_id);
CREATE INDEX IF NOT EXISTS idx_conv_agent ON conversations(agent_id);
CREATE INDEX IF NOT EXISTS idx_conv_agent_instance ON conversations(agent_instance_id);
CREATE TABLE IF NOT EXISTS conversation_state (
 conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
 providers TEXT NOT NULL, vendors TEXT NOT NULL, modalities TEXT NOT NULL,
 image_count INTEGER NOT NULL, pdf_page_count INTEGER NOT NULL,
 audio_duration_seconds REAL NOT NULL DEFAULT 0, video_duration_seconds REAL NOT NULL DEFAULT 0,
 last_context_usage TEXT, focus_state TEXT
 );
CREATE TABLE IF NOT EXISTS provider_state (
 conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
 provider TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY(conversation_id, provider)
 );
CREATE TABLE IF NOT EXISTS pending_tool_results (
 conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
 assistant_message_index INTEGER NOT NULL, tool_use_id TEXT NOT NULL, result_part TEXT NOT NULL,
 PRIMARY KEY(conversation_id, assistant_message_index, tool_use_id)
 );
CREATE TABLE IF NOT EXISTS conversation_configuration (
 conversation_id TEXT PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
 general_system_prompt_template_id TEXT NOT NULL, tool_ids TEXT NOT NULL
 );
"""


def _create_fresh_db(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=OFF")
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
    tables = [row[0] for row in cursor.fetchall()]
    for tbl in tables:
        cursor.execute(f"DROP TABLE IF EXISTS {tbl}")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.executescript(_SCHEMA)
    conn.commit()
    conn.close()


def _alter_db_columns(db_path: Path) -> list[str]:
    changes = []
    if not db_path.exists():
        _create_fresh_db(db_path)
        changes.append("数据库不存在，已新建标准数据库")
        return changes

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row

    # 1. conversation_state
    state_cols = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(conversation_state)").fetchall()
    }
    if state_cols:
        if "audio_duration_seconds" not in state_cols:
            conn.execute(
                "ALTER TABLE conversation_state ADD COLUMN audio_duration_seconds REAL NOT NULL DEFAULT 0"
            )
            changes.append("conversation_state 添加 audio_duration_seconds 列")
        if "video_duration_seconds" not in state_cols:
            conn.execute(
                "ALTER TABLE conversation_state ADD COLUMN video_duration_seconds REAL NOT NULL DEFAULT 0"
            )
            changes.append("conversation_state 添加 video_duration_seconds 列")
        if "last_context_usage" not in state_cols:
            conn.execute("ALTER TABLE conversation_state ADD COLUMN last_context_usage TEXT")
            changes.append("conversation_state 添加 last_context_usage 列")
        if "focus_state" not in state_cols:
            conn.execute("ALTER TABLE conversation_state ADD COLUMN focus_state TEXT")
            changes.append("conversation_state 添加 focus_state 列")

    # 2. conversation_configuration
    config_cols = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(conversation_configuration)").fetchall()
    }
    if config_cols:
        if "general_system_prompt_template_id" not in config_cols:
            conn.execute(
                "ALTER TABLE conversation_configuration ADD COLUMN general_system_prompt_template_id TEXT NOT NULL DEFAULT 'default'"
            )
            changes.append("conversation_configuration 添加 general_system_prompt_template_id 列")
        if "tool_ids" not in config_cols:
            conn.execute(
                "ALTER TABLE conversation_configuration ADD COLUMN tool_ids TEXT NOT NULL DEFAULT '[]'"
            )
            changes.append("conversation_configuration 添加 tool_ids 列")

    # 3. pending_tool_results
    pending_cols = {
        row["name"]
        for row in conn.execute("PRAGMA table_info(pending_tool_results)").fetchall()
    }
    if pending_cols:
        if "tool_use_id" not in pending_cols:
            if "tool_use_ref" in pending_cols:
                try:
                    conn.execute("ALTER TABLE pending_tool_results RENAME COLUMN tool_use_ref TO tool_use_id")
                    changes.append("pending_tool_results 重命名 tool_use_ref 为 tool_use_id")
                except Exception:
                    conn.execute("ALTER TABLE pending_tool_results ADD COLUMN tool_use_id TEXT")
                    changes.append("pending_tool_results 添加 tool_use_id 列")
            else:
                conn.execute("ALTER TABLE pending_tool_results ADD COLUMN tool_use_id TEXT")
                changes.append("pending_tool_results 添加 tool_use_id 列")

    conn.commit()
    conn.close()
    return changes


def _reset_agent_runtime_bindings(data_dir: Path) -> list[str]:
    """重置 agent_runtime.db 中残留的旧 conversation 关联与未终态任务"""
    candidates = [
        data_dir / "agent-runtime" / "agent_runtime.db",
        data_dir / "agent_runtime" / "agent_runtime.db",
        data_dir / "agent_runtime.db",
    ]
    runtime_db = None
    for p in candidates:
        if p.exists():
            runtime_db = p
            break
    if not runtime_db:
        return []

    changes = []
    conn = sqlite3.connect(str(runtime_db))
    cursor = conn.cursor()

    # 检查 agent_instances
    try:
        cursor.execute("UPDATE agent_instances SET conversation_id = NULL WHERE conversation_id IS NOT NULL")
        if cursor.rowcount > 0:
            changes.append(f"agent_instances: 清除了 {cursor.rowcount} 个实例的旧 conversation_id 绑定")
    except Exception as e:
        changes.append(f"agent_instances 更新跳过: {e}")

    # 检查 agent_tasks 未终态任务置为已结束
    try:
        cursor.execute(
            "UPDATE agent_tasks SET status = 'completed', failure_message = 'runtime_message_model_upgraded' WHERE status = 'unfinished'"
        )
        if cursor.rowcount > 0:
            changes.append(f"agent_tasks: 标记并结束了 {cursor.rowcount} 个未终态历史任务")
    except Exception as e:
        changes.append(f"agent_tasks 更新跳过: {e}")

    conn.commit()
    conn.close()
    return changes


def _prune_old_backups(target_dir: Path, keep_backups: int, current_backup_dir: Path) -> None:
    """除本次新建的备份外，只额外保留最近 keep_backups 份历史备份。

    目录名带 %Y%m%d_%H%M%S 时间戳，字典序即时间序。本次新建的那份按解析后路径排除，永不被删。
    """
    if keep_backups < 0:
        return
    try:
        current_resolved = current_backup_dir.resolve()
    except OSError:
        current_resolved = current_backup_dir

    candidates: list[Path] = []
    for entry in target_dir.glob("_backup_pre_upgrade_*"):
        if not entry.is_dir():
            continue
        try:
            if entry.resolve() == current_resolved:
                continue
        except OSError:
            continue
        candidates.append(entry)

    candidates.sort(key=lambda item: item.name, reverse=True)
    for stale in candidates[keep_backups:]:
        size_bytes = 0
        for file_path in stale.rglob("*"):
            try:
                if file_path.is_file():
                    size_bytes += file_path.stat().st_size
            except OSError:
                continue
        shutil.rmtree(stale, ignore_errors=True)
        if stale.exists():
            print(f"[WARN] 历史备份删除失败，需手动处理: {stale}")
        else:
            print(f"[OK] 已清理历史备份 {stale.name}（释放 {size_bytes / 1024 / 1024:.1f} MB）")


def process_directory(target_dir: Path, mode: str, keep_backups: int = 1) -> None:
    print(f"\n==================================================")
    print(f"正在处理数据根目录: {target_dir}")
    print(f"处理模式: {mode.upper()}")
    print(f"==================================================")

    conv_dir = target_dir / "conversations"
    db_path = conv_dir / "conversations.db"
    messages_dir = conv_dir / "messages"
    messages_log_dir = conv_dir / "messages_log"

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_dir = target_dir / f"_backup_pre_upgrade_{timestamp}"

    if mode == "clean":
        # 1. 备份
        backup_created = False
        if db_path.exists() or messages_dir.exists():
            backup_dir.mkdir(parents=True, exist_ok=True)
            if db_path.exists():
                shutil.copy2(db_path, backup_dir / "conversations.db")
                backup_created = True
            if messages_dir.exists():
                shutil.copytree(messages_dir, backup_dir / "messages", dirs_exist_ok=True)
                backup_created = True
            if messages_log_dir.exists():
                shutil.copytree(messages_log_dir, backup_dir / "messages_log", dirs_exist_ok=True)
                backup_created = True

        if backup_created:
            print(f"[OK] 已将旧会话数据完整备份至: {backup_dir}")

        # 2. 清空并重建 conversations.db
        _create_fresh_db(db_path)
        print(f"[OK] 已重建全新的空 conversations.db（包含最新标准表结构）")

        # 3. 清理旧 messages 目录
        if messages_dir.exists():
            shutil.rmtree(messages_dir, ignore_errors=True)
            messages_dir.mkdir(parents=True, exist_ok=True)
            print(f"[OK] 已清空旧的 messages/ JSONL 消息文件（格式不兼容）")

        if messages_log_dir.exists():
            shutil.rmtree(messages_log_dir, ignore_errors=True)
            messages_log_dir.mkdir(parents=True, exist_ok=True)
            print(f"[OK] 已清空旧的 messages_log/ 目录")

        # 4. 重置 agent_runtime.db 中的悬挂绑定
        runtime_changes = _reset_agent_runtime_bindings(target_dir)
        for rc in runtime_changes:
            print(f"[OK] {rc}")

        print(f"[OK] clean 处理完成！历史前端聊天气泡保持不变，底层大模型会话已准备就绪。")

    elif mode == "alter":
        # 仅执行 ALTER TABLE 补丁
        if db_path.exists():
            backup_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(db_path, backup_dir / "conversations.db")
            print(f"[OK] 已备份数据库至: {backup_dir / 'conversations.db'}")

        changes = _alter_db_columns(db_path)
        if changes:
            for c in changes:
                print(f"[OK] {c}")
        else:
            print("[INFO] 表结构已包含全部所需最新列，无需补丁。")

        print("[WARN] 警告: alter 模式仅修改数据库列定义。现有 JSONL 历史消息由于是旧 UniMessage 结构，新引擎尝试读取时仍会触发反序列化错误。建议使用 clean 模式。")

    _prune_old_backups(target_dir, keep_backups, backup_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description="统一消息模型数据库升级与历史会话清理工具")
    parser.add_argument(
        "--mode",
        choices=["clean", "alter"],
        default="clean",
        help="处理模式: clean (彻底清空旧会话并备份重建，推荐) / alter (仅打补丁增补表结构)",
    )
    parser.add_argument(
        "--data-dir",
        type=str,
        default=None,
        help="指定数据根目录（如 ~/.spread-ai-dev 或 ~/.spread-ai）。不指定时自动扫描常见目录。",
    )
    parser.add_argument(
        "--keep-backups",
        type=int,
        default=1,
        help=(
            "除本次新建的备份外，额外保留最近 N 份历史 _backup_pre_upgrade_* 目录（默认 1）。"
            "本次新建的备份永不被删；传负数表示完全不清理历史备份。"
        ),
    )
    args = parser.parse_args()

    if args.data_dir:
        target_dirs = [Path(args.data_dir).expanduser().resolve()]
    else:
        # 默认自动检测本地常用的两套运行态数据根
        candidates = [
            Path(os.path.expanduser("~/.spread-ai-dev")).resolve(),
            Path(os.path.expanduser("~/.spread-ai")).resolve(),
        ]
        target_dirs = [p for p in candidates if p.exists()]

    if not target_dirs:
        print("未找到任何有效的数据根目录。可通过 --data-dir 显式指定。")
        sys.exit(1)

    for d in target_dirs:
        process_directory(d, args.mode, args.keep_backups)

    print("\n所有操作已完成！")


if __name__ == "__main__":
    main()
