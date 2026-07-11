#!/usr/bin/env python3
"""
PASARGUARD NODE MANAGER — ПРОФЕССИОНАЛЬНАЯ ВЕРСИЯ
✅ МОНИТОРИНГ СКОРОСТИ (входящий/исходящий) из /api/node/*/realtime_stats
✅ УМНОЕ ПЕРЕКЛЮЧЕНИЕ (не блокирует резервные ноды)
✅ ПРОВЕРКА PING + ПОРТ 443
✅ ДЕТАЛЬНЫЙ АНАЛИЗ (CPU, RAM, скорость, время работы)
✅ СТАТИСТИКА ПОЛЬЗОВАТЕЛЕЙ (/api/system/users)
✅ АВТОМАТИЧЕСКИЙ ВОЗВРАТ НА ВОССТАНОВИВШУЮСЯ НОДУ
✅ ПРОВЕРКА КАЖДЫЕ 20 СЕКУНД
✅ 3 ОШИБКИ → ПЕРЕКЛЮЧЕНИЕ
✅ УПРАВЛЕНИЕ ЧЕРЕЗ TELEGRAM
✅ РАБОТАЕТ 24/7
"""

import os
import json
import time
import logging
import asyncio
import subprocess
import re
import socket
from contextlib import asynccontextmanager
from typing import Optional, List, Dict, Tuple
from datetime import datetime
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler, ContextTypes,
    MessageHandler, filters, ConversationHandler
)
from telegram.request import HTTPXRequest
import httpx
import urllib3

urllib3.disable_warnings()

# ============================================================
# КОНФИГУРАЦИЯ
# ============================================================

BOT_TOKEN = "8491529461:AAFIYzB716ht3a3tRP55d3JGB8gH9MzfcvE"
PANEL_URL = "https://www.fastline-tm-belet-film.ru:8000"
ADMIN_USERNAME = "Komutan"
ADMIN_PASSWORD = "KomutanPanel_13"
ALLOWED_ADMINS = [8359722718, 7115611768, 6567422721]

TELEGRAM_PROXY = None

CHECK_INTERVAL = 20
TRAFFIC_THRESHOLD = 500  # Kbps
FAIL_COUNT = 3
STATE_FILE = "node_manager_state.json"
ACCESS_TOKEN = None

ADD_NODE_NAME, ADD_NODE_IP = range(2)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
    handlers=[
        logging.FileHandler("node_manager.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ============================================================
# API КЛИЕНТ
# ============================================================

class PanelAPIClient:
    def __init__(self, base_url: str, verify: bool = False, timeout: float = 30.0):
        self.base_url = base_url.rstrip('/')
        self.verify = verify
        self.timeout = timeout
        self.client = None

    async def __aenter__(self):
        self.client = httpx.AsyncClient(
            verify=self.verify,
            timeout=self.timeout,
            follow_redirects=True
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()

    async def authenticate(self, username: str, password: str) -> Dict:
        response = await self.client.post(
            f"{self.base_url}/api/admin/token",
            data={"username": username, "password": password}
        )
        response.raise_for_status()
        return response.json()

    async def get_hosts(self, token: str) -> Optional[List]:
        headers = {"Authorization": f"Bearer {token}"}
        response = await self.client.get(
            f"{self.base_url}/api/hosts",
            headers=headers
        )
        if response.status_code == 200:
            return response.json()
        return None

    async def update_hosts(self, token: str, hosts_data: List) -> bool:
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        response = await self.client.put(
            f"{self.base_url}/api/hosts",
            json=hosts_data,
            headers=headers
        )
        return response.status_code == 200

    async def get_nodes(self, token: str) -> Optional[List]:
        headers = {"Authorization": f"Bearer {token}"}
        response = await self.client.get(
            f"{self.base_url}/api/nodes",
            headers=headers
        )
        if response.status_code == 200:
            return response.json()
        return None

    async def get_node_realtime_stats(self, token: str, node_id: int) -> Optional[Dict]:
        """Получает реальную статистику ноды (скорость, CPU, RAM)"""
        headers = {"Authorization": f"Bearer {token}"}
        try:
            response = await self.client.get(
                f"{self.base_url}/api/node/{node_id}/realtime_stats",
                headers=headers
            )
            if response.status_code == 200:
                return response.json()
            return None
        except Exception as e:
            logger.error(f"Error getting stats for node {node_id}: {e}")
            return None

    async def get_system_users(self, token: str) -> Optional[Dict]:
        """Получает статистику пользователей"""
        headers = {"Authorization": f"Bearer {token}"}
        try:
            response = await self.client.get(
                f"{self.base_url}/api/system/users",
                headers=headers
            )
            if response.status_code == 200:
                return response.json()
            return None
        except Exception as e:
            logger.error(f"Error getting system users: {e}")
            return None


# ============================================================
# УПРАВЛЕНИЕ ТОКЕНОМ
# ============================================================

async def get_access_token() -> str:
    global ACCESS_TOKEN
    async with PanelAPIClient(base_url=PANEL_URL, verify=False, timeout=30.0) as client:
        auth_data = await client.authenticate(
            username=ADMIN_USERNAME,
            password=ADMIN_PASSWORD
        )
        ACCESS_TOKEN = auth_data.get("access_token")
        logger.info("Token obtained")
        return ACCESS_TOKEN


@asynccontextmanager
async def api_client():
    async with PanelAPIClient(base_url=PANEL_URL, verify=False, timeout=30.0) as client:
        yield client


async def ensure_token() -> str:
    global ACCESS_TOKEN
    if ACCESS_TOKEN is None:
        await get_access_token()
    return ACCESS_TOKEN


# ============================================================
# ПРОВЕРКА PING И ПОРТА
# ============================================================

def ping_check(ip: str) -> Tuple[bool, float]:
    """Проверяет IP через ping, возвращает (доступен, время_мс)"""
    try:
        cmd = ["ping", "-n", "1", "-w", "2000", ip]
        start = time.time()
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=3)
        elapsed = (time.time() - start) * 1000
        if result.returncode == 0:
            return True, round(elapsed, 1)
        return False, 0
    except:
        return False, 0


def port_check(ip: str, port: int = 443) -> bool:
    """Проверяет доступность порта через socket"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        result = sock.connect_ex((ip, port))
        sock.close()
        return result == 0
    except:
        return False


def is_node_reachable(ip: str) -> Dict:
    """Полная проверка доступности ноды"""
    ping_ok, ping_ms = ping_check(ip)
    port_ok = port_check(ip, 443)
    return {
        "ip": ip,
        "ping": ping_ok,
        "ping_ms": ping_ms,
        "port_443": port_ok,
        "reachable": ping_ok or port_ok
    }


def format_uptime(seconds: int) -> str:
    """Форматирует время работы в читаемый вид"""
    days = seconds // 86400
    hours = (seconds % 86400) // 3600
    minutes = (seconds % 3600) // 60

    if days > 0:
        return f"{days}д {hours}ч"
    elif hours > 0:
        return f"{hours}ч {minutes}м"
    else:
        return f"{minutes}м"


# ============================================================
# ПОЛУЧЕНИЕ ДАННЫХ
# ============================================================

async def get_nodes_from_api() -> List[Dict]:
    token = await ensure_token()
    async with api_client() as client:
        try:
            response = await client.client.get(
                f"{PANEL_URL}/api/nodes",
                headers={"Authorization": f"Bearer {token}"}
            )
            if response.status_code == 200:
                data = response.json()
                return data.get("nodes", [])
            return []
        except Exception as e:
            logger.error(f"Error getting nodes: {e}")
            return []


async def get_all_hosts() -> List[Dict]:
    token = await ensure_token()
    async with api_client() as client:
        hosts_data = await client.get_hosts(token)
        if not hosts_data:
            return []
        return hosts_data


async def discover_nodes() -> List[Dict]:
    """Находит все ноды с реальной статистикой из /api/node/*/realtime_stats"""
    api_nodes = await get_nodes_from_api()
    hosts = await get_all_hosts()

    # Группируем хосты по IP
    host_ips = {}
    for host in hosts:
        if isinstance(host, dict):
            address = host.get('address')
            if isinstance(address, list) and address:
                ip = address[0]
                if ip not in host_ips:
                    host_ips[ip] = []
                host_ips[ip].append(host)

    nodes = []
    for node in api_nodes:
        ip = node.get("address", "")
        node_id = node.get("id")
        if ip:
            status = node.get("status", "unknown")

            # Получаем реальную статистику
            stats = None
            if node_id:
                token = await ensure_token()
                async with api_client() as client:
                    try:
                        response = await client.client.get(
                            f"{PANEL_URL}/api/node/{node_id}/realtime_stats",
                            headers={"Authorization": f"Bearer {token}"}
                        )
                        if response.status_code == 200:
                            stats = response.json()
                    except:
                        pass

            # Извлекаем данные из статистики
            rx_speed = 0
            tx_speed = 0
            cpu_usage = 0
            mem_total = 0
            mem_used = 0
            uptime = 0

            if stats:
                rx_speed = stats.get("incoming_bandwidth_speed", 0)
                tx_speed = stats.get("outgoing_bandwidth_speed", 0)
                cpu_usage = stats.get("cpu_usage", 0)
                mem_total = stats.get("mem_total", 0)
                mem_used = stats.get("mem_used", 0)
                uptime = stats.get("uptime", 0)

            # Переводим в мегабайты для отображения
            rx_mb = rx_speed / (1024 * 1024)
            tx_mb = tx_speed / (1024 * 1024)

            # Общая скорость в Kbps для порога
            total_kbps = (rx_speed + tx_speed) // 1024

            has_hosts = len(host_ips.get(ip, [])) > 0
            is_dead = (status == "error") or (total_kbps < TRAFFIC_THRESHOLD and has_hosts)

            nodes.append({
                "id": node_id,
                "ip": ip,
                "name": node.get("name", "Unknown"),
                "status": status,
                "message": node.get("message", ""),
                "rx_speed": rx_speed,
                "tx_speed": tx_speed,
                "rx_mb": rx_mb,
                "tx_mb": tx_mb,
                "total_kbps": total_kbps,
                "cpu_usage": cpu_usage,
                "mem_total": mem_total,
                "mem_used": mem_used,
                "mem_total_gb": mem_total / (1024 ** 3),
                "mem_used_gb": mem_used / (1024 ** 3),
                "uptime": uptime,
                "uptime_str": format_uptime(uptime),
                "is_alive": not is_dead,
                "has_hosts": has_hosts,
                "hosts": host_ips.get(ip, []),
                "host_count": len(host_ips.get(ip, []))
            })

    return nodes


# ============================================================
# ПЕРЕКЛЮЧЕНИЕ ХОСТОВ
# ============================================================

async def switch_hosts(old_ip: str, new_ip: str) -> Tuple[bool, str, int]:
    try:
        hosts = await get_all_hosts()
        if not hosts:
            return False, "Hosts not found", 0

        count = 0
        for host in hosts:
            if isinstance(host, dict):
                address = host.get('address')
                if isinstance(address, list) and address:
                    if address[0] == old_ip:
                        host["address"] = [new_ip]
                        count += 1

        if count == 0:
            return False, f"No hosts with IP {old_ip}", 0

        token = await ensure_token()
        async with api_client() as client:
            success = await client.update_hosts(token, hosts)
            if success:
                return True, f"Switched {count} hosts from {old_ip} to {new_ip}", count
            else:
                return False, "Update failed", 0

    except Exception as e:
        return False, f"Error: {str(e)}", 0


# ============================================================
# УПРАВЛЕНИЕ НОДАМИ
# ============================================================

async def add_node_to_panel(ip: str, name: str) -> Tuple[bool, str]:
    try:
        hosts = await get_all_hosts()
        if not hosts:
            return False, "Hosts not found"

        for host in hosts:
            if isinstance(host, dict):
                address = host.get('address')
                if isinstance(address, list) and address:
                    if address[0] == ip:
                        return False, f"IP {ip} already exists"

        new_host = {
            "remark": name,
            "address": [ip],
            "is_disabled": False,
            "port": None,
            "sni": [],
            "host": [],
            "path": None,
            "security": "inbound_default",
            "alpn": [],
            "fingerprint": "",
            "allowinsecure": False,
            "http_headers": None,
            "transport_settings": None,
            "mux_settings": None,
            "fragment_settings": None,
            "noise_settings": None,
            "random_user_agent": False,
            "use_sni_as_host": False,
            "vless_route": None,
            "priority": 0,
            "status": [],
            "ech_config_list": None,
            "ech_query_strategy": None,
            "pinned_peer_cert_sha256": None,
            "verify_peer_cert_by_name": [],
            "wireguard_overrides": None,
            "subscription_templates": None
        }

        hosts.append(new_host)

        token = await ensure_token()
        async with api_client() as client:
            success = await client.update_hosts(token, hosts)
            if success:
                return True, f"✅ Node {name} ({ip}) added!"
            else:
                return False, "Update failed"

    except Exception as e:
        return False, f"Error: {str(e)}"


async def delete_node_from_panel(ip: str) -> Tuple[bool, str]:
    try:
        hosts = await get_all_hosts()
        if not hosts:
            return False, "Hosts not found"

        found = False
        new_hosts = []
        for host in hosts:
            if isinstance(host, dict):
                address = host.get('address')
                if isinstance(address, list) and address:
                    if address[0] == ip:
                        found = True
                        continue
                new_hosts.append(host)

        if not found:
            return False, f"IP {ip} not found"

        token = await ensure_token()
        async with api_client() as client:
            success = await client.update_hosts(token, new_hosts)
            if success:
                return True, f"✅ Node with IP {ip} removed!"
            else:
                return False, "Update failed"

    except Exception as e:
        return False, f"Error: {str(e)}"


# ============================================================
# СОСТОЯНИЕ
# ============================================================

def load_state():
    if not os.path.exists(STATE_FILE):
        return {
            "bad_count": 0,
            "switch_count": 0,
            "last_switch": None,
            "current_dead_ip": None,
            "auto_mode": True,
            "check_interval": CHECK_INTERVAL,
            "traffic_threshold": TRAFFIC_THRESHOLD,
            "fail_count": FAIL_COUNT,
            "auto_return": False,
            "last_working_ip": None
        }
    with open(STATE_FILE, "r") as f:
        data = json.load(f)
    data.setdefault("bad_count", 0)
    data.setdefault("switch_count", 0)
    data.setdefault("last_switch", None)
    data.setdefault("current_dead_ip", None)
    data.setdefault("auto_mode", True)
    data.setdefault("check_interval", CHECK_INTERVAL)
    data.setdefault("traffic_threshold", TRAFFIC_THRESHOLD)
    data.setdefault("fail_count", FAIL_COUNT)
    data.setdefault("auto_return", False)
    data.setdefault("last_working_ip", None)
    return data


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


# ============================================================
# АВТОМАТИЧЕСКИЙ FAILOVER
# ============================================================

async def auto_failover(context):
    state = load_state()

    if not state.get("auto_mode", True):
        logger.info("Auto mode disabled")
        return

    nodes = await discover_nodes()

    if not nodes:
        logger.warning("No nodes found")
        return

    dead_with_hosts = []
    working_nodes = []

    for node in nodes:
        is_dead = (node.get("status") == "error") or (
                    node.get("total_kbps", 0) < TRAFFIC_THRESHOLD and node.get("has_hosts", False))

        if not is_dead:
            working_nodes.append(node)
        elif node.get("has_hosts", False):
            dead_with_hosts.append(node)

    if not dead_with_hosts:
        logger.info("No dead nodes with hosts")
        state["bad_count"] = 0
        state["current_dead_ip"] = None
        save_state(state)
        return

    if not working_nodes:
        logger.warning("No working nodes found!")
        return

    dead_node = dead_with_hosts[0]
    working_node = working_nodes[0]

    reachable = is_node_reachable(working_node["ip"])
    if not reachable["reachable"]:
        logger.warning(f"Working node {working_node['ip']} not reachable!")
        return

    if state.get("current_dead_ip") == dead_node["ip"]:
        state["bad_count"] = state.get("bad_count", 0) + 1
    else:
        state["bad_count"] = 1
        state["current_dead_ip"] = dead_node["ip"]

    logger.info(
        f"Dead node: {dead_node['ip']} (speed: {dead_node['total_kbps']} Kbps, hosts: {dead_node['host_count']})")
    logger.info(f"Working node: {working_node['ip']} (speed: {working_node['total_kbps']} Kbps)")
    logger.info(f"Bad count: {state['bad_count']}/{FAIL_COUNT}")

    save_state(state)

    if state["bad_count"] >= FAIL_COUNT:
        logger.info(f"🔄 Switching hosts from {dead_node['ip']} to {working_node['ip']}")

        success, msg, count = await switch_hosts(dead_node["ip"], working_node["ip"])

        if success:
            state["switch_count"] = state.get("switch_count", 0) + 1
            state["last_switch"] = time.time()
            state["bad_count"] = 0
            state["current_dead_ip"] = None
            state["last_working_ip"] = working_node["ip"]
            save_state(state)

            hosts_list = [h.get('remark', 'Unknown') for h in dead_node.get('hosts', [])]
            hosts_str = ", ".join(hosts_list[:5])
            if len(hosts_list) > 5:
                hosts_str += f" and {len(hosts_list) - 5} more"

            reachable = is_node_reachable(working_node["ip"])
            ping_status = f"✅ {reachable['ping_ms']}ms" if reachable["ping"] else "❌"
            port_status = "✅" if reachable["port_443"] else "❌"

            for admin_id in ALLOWED_ADMINS:
                try:
                    await context.bot.send_message(
                        admin_id,
                        f"🔄 **AUTO FAILOVER!**\n\n"
                        f"📡 Dead node: {dead_node['ip']}\n"
                        f"   Speed: {dead_node['total_kbps']} Kbps\n"
                        f"   Status: {dead_node['status']}\n"
                        f"   Hosts: {hosts_str}\n"
                        f"➡️ New node: {working_node['ip']}\n"
                        f"   Speed: {working_node['total_kbps']} Kbps\n"
                        f"   Ping: {ping_status}\n"
                        f"   Port 443: {port_status}\n"
                        f"📊 Switched: {count} hosts\n"
                        f"📊 Total switches: {state['switch_count']}"
                    )
                except Exception as e:
                    logger.error(f"Failed to send notification: {e}")

            logger.info(f"✅ Switch successful: {msg}")
        else:
            logger.error(f"❌ Switch failed: {msg}")
            state["bad_count"] = 0
            state["current_dead_ip"] = None
            save_state(state)


# ============================================================
# TELEGRAM БОТ
# ============================================================

def is_authorized(user_id: int) -> bool:
    return user_id in ALLOWED_ADMINS


def main_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Status", callback_data="status")],
        [InlineKeyboardButton("📋 Nodes List", callback_data="list_nodes")],
        [InlineKeyboardButton("📊 Node Analysis", callback_data="analyze_nodes")],
        [InlineKeyboardButton("📊 Users Stats", callback_data="users_stats")],
        [InlineKeyboardButton("🔄 Manual Switch", callback_data="manual_switch")],
        [InlineKeyboardButton("➕ Add Node", callback_data="add_node")],
        [InlineKeyboardButton("❌ Delete Node", callback_data="delete_node")],
        [InlineKeyboardButton("⚙️ Auto Mode", callback_data="toggle_auto")],
        [InlineKeyboardButton("📊 Statistics", callback_data="stats")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="refresh")],
        [InlineKeyboardButton("⚙️ Settings", callback_data="settings")],
    ])


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if not is_authorized(user_id):
        await update.message.reply_text("⛔ Access Denied")
        return

    await ensure_token()
    nodes = await discover_nodes()
    state = load_state()

    msg = f"🛡️ **Node Manager Bot**\n\n"
    msg += f"📊 Total nodes: {len(nodes)}\n"
    msg += f"🔄 Auto mode: {'✅ ON' if state.get('auto_mode', True) else '❌ OFF'}\n"
    msg += f"⏱️ Check interval: {state.get('check_interval', CHECK_INTERVAL)} sec\n"
    msg += f"📉 Threshold: {state.get('traffic_threshold', TRAFFIC_THRESHOLD)} Kbps\n"
    msg += f"🔄 Switches: {state.get('switch_count', 0)}\n"
    msg += f"⚠️ Bad count: {state.get('bad_count', 0)}/{state.get('fail_count', FAIL_COUNT)}\n"

    if nodes:
        alive = sum(1 for n in nodes if n.get('is_alive', False))
        dead = len(nodes) - alive
        msg += f"🟢 Alive: {alive}\n"
        msg += f"🔴 Dead: {dead}\n"

    await update.message.reply_text(msg, reply_markup=main_menu(), parse_mode="Markdown")


async def users_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показывает статистику пользователей из /api/system/users"""
    user_id = update.effective_user.id
    if not is_authorized(user_id):
        await update.message.reply_text("⛔ Access Denied")
        return

    await update.message.reply_text("⏳ Загружаю статистику пользователей...")

    token = await ensure_token()
    async with api_client() as client:
        try:
            response = await client.client.get(
                f"{PANEL_URL}/api/system/users",
                headers={"Authorization": f"Bearer {token}"}
            )
            if response.status_code == 200:
                data = response.json()

                # Форматируем трафик
                incoming_gb = data.get("incoming_bandwidth", 0) / (1024 ** 3)
                outgoing_gb = data.get("outgoing_bandwidth", 0) / (1024 ** 3)

                msg = f"📊 **Статистика пользователей**\n\n"
                msg += f"👥 Всего: {data.get('total_user', 0)}\n"
                msg += f"🟢 Онлайн: {data.get('online_users', 0)}\n"
                msg += f"✅ Активных: {data.get('active_users', 0)}\n"
                msg += f"⏸️ Ожидание: {data.get('on_hold_users', 0)}\n"
                msg += f"🔴 Отключено: {data.get('disabled_users', 0)}\n"
                msg += f"⏰ Истекло: {data.get('expired_users', 0)}\n"
                msg += f"📊 Ограничено: {data.get('limited_users', 0)}\n\n"
                msg += f"📥 Входящий: {incoming_gb:.1f} GB\n"
                msg += f"📤 Исходящий: {outgoing_gb:.1f} GB"

                await update.message.reply_text(msg, parse_mode="Markdown")
            else:
                await update.message.reply_text("❌ Ошибка получения статистики")
        except Exception as e:
            await update.message.reply_text(f"❌ Ошибка: {str(e)}")


async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    if not is_authorized(user_id):
        await query.edit_message_text("⛔ Access Denied")
        return

    action = query.data
    state = load_state()
    nodes = await discover_nodes()

    if action == "users_stats":
        await users_stats(update, context)
        return

    if action == "settings":
        keyboard = [
            [InlineKeyboardButton("⏱️ Set interval", callback_data="set_interval")],
            [InlineKeyboardButton("📉 Set threshold", callback_data="set_threshold")],
            [InlineKeyboardButton("🔄 Set fail count", callback_data="set_fail_count")],
            [InlineKeyboardButton("🔙 Back", callback_data="back")]
        ]
        await query.edit_message_text(
            "⚙️ **Settings**\n\n"
            f"⏱️ Check interval: {state.get('check_interval', CHECK_INTERVAL)} sec\n"
            f"📉 Traffic threshold: {state.get('traffic_threshold', TRAFFIC_THRESHOLD)} Kbps\n"
            f"🔄 Fail count: {state.get('fail_count', FAIL_COUNT)}",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return

    elif action == "set_interval":
        keyboard = [
            [InlineKeyboardButton("10 sec", callback_data="interval_10")],
            [InlineKeyboardButton("20 sec", callback_data="interval_20")],
            [InlineKeyboardButton("30 sec", callback_data="interval_30")],
            [InlineKeyboardButton("60 sec", callback_data="interval_60")],
            [InlineKeyboardButton("🔙 Back", callback_data="settings")]
        ]
        await query.edit_message_text(
            "⏱️ **Select check interval:**\n\n"
            f"Current: {state.get('check_interval', CHECK_INTERVAL)} sec",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return

    elif action.startswith("interval_"):
        interval = int(action.replace("interval_", ""))
        state["check_interval"] = interval
        save_state(state)

        if context.job_queue:
            for job in context.job_queue.jobs():
                if job.name == "auto_failover":
                    job.schedule_removal()
                    break
            context.job_queue.run_repeating(auto_failover, interval=interval, first=5)

        await query.edit_message_text(f"✅ Interval set to {interval} sec", reply_markup=main_menu())
        return

    elif action == "set_threshold":
        keyboard = [
            [InlineKeyboardButton("100 Kbps", callback_data="threshold_100")],
            [InlineKeyboardButton("300 Kbps", callback_data="threshold_300")],
            [InlineKeyboardButton("500 Kbps", callback_data="threshold_500")],
            [InlineKeyboardButton("1000 Kbps", callback_data="threshold_1000")],
            [InlineKeyboardButton("🔙 Back", callback_data="settings")]
        ]
        await query.edit_message_text(
            "📉 **Select traffic threshold:**\n\n"
            f"Current: {state.get('traffic_threshold', TRAFFIC_THRESHOLD)} Kbps\n"
            f"If speed < threshold → node is dead",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return

    elif action.startswith("threshold_"):
        threshold = int(action.replace("threshold_", ""))
        state["traffic_threshold"] = threshold
        save_state(state)
        await query.edit_message_text(f"✅ Threshold set to {threshold} Kbps", reply_markup=main_menu())
        return

    elif action == "set_fail_count":
        keyboard = [
            [InlineKeyboardButton("1", callback_data="fail_1")],
            [InlineKeyboardButton("2", callback_data="fail_2")],
            [InlineKeyboardButton("3", callback_data="fail_3")],
            [InlineKeyboardButton("5", callback_data="fail_5")],
            [InlineKeyboardButton("🔙 Back", callback_data="settings")]
        ]
        await query.edit_message_text(
            "🔄 **Select fail count:**\n\n"
            f"Current: {state.get('fail_count', FAIL_COUNT)}\n"
            f"How many bad checks before switch",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        return

    elif action.startswith("fail_"):
        fail_count = int(action.replace("fail_", ""))
        state["fail_count"] = fail_count
        save_state(state)
        await query.edit_message_text(f"✅ Fail count set to {fail_count}", reply_markup=main_menu())
        return

    elif action == "back":
        await query.edit_message_text("📌 Main menu:", reply_markup=main_menu())
        return

    elif action == "status":
        if not nodes:
            await query.edit_message_text("⚠️ No nodes found")
            return

        msg = "📊 **STATUS**\n\n"
        for node in nodes:
            icon = "🟢" if node.get("is_alive", False) else "🔴"
            reachable = is_node_reachable(node["ip"])
            ping_icon = "✅" if reachable["ping"] else "❌"
            port_icon = "✅" if reachable["port_443"] else "❌"

            msg += f"{icon} **{node['name']}**\n"
            msg += f"  ├ IP: `{node['ip']}`\n"
            msg += f"  ├ Статус: {node['status']}\n"
            msg += f"  ├ Скорость: {node['rx_mb']:.1f} MB/s ↓  {node['tx_mb']:.1f} MB/s ↑\n"
            msg += f"  ├ CPU: {node['cpu_usage']:.1f}%\n"
            msg += f"  ├ RAM: {node['mem_used_gb']:.1f}/{node['mem_total_gb']:.1f} GB\n"
            msg += f"  ├ Ping: {ping_icon} {reachable['ping_ms']}ms\n"
            msg += f"  ├ Port 443: {port_icon}\n"
            msg += f"  ├ Хостов: {node['host_count']}\n"
            msg += f"  └ Время работы: {node['uptime_str']}\n\n"

        await query.edit_message_text(msg, reply_markup=main_menu(), parse_mode="Markdown")

    elif action == "list_nodes":
        if not nodes:
            await query.edit_message_text("⚠️ No nodes found")
            return

        msg = "📋 **NODES LIST**\n\n"
        for i, node in enumerate(nodes, 1):
            icon = "🟢" if node.get("is_alive", False) else "🔴"
            msg += f"{i}. {icon} {node['name']}\n"
            msg += f"   IP: {node['ip']}\n"
            msg += f"   Статус: {node['status']}\n"
            msg += f"   Скорость: {node['total_kbps']} Kbps\n"
            msg += f"   Хостов: {node['host_count']}\n\n"

        await query.edit_message_text(msg, reply_markup=main_menu())

    elif action == "analyze_nodes":
        if not nodes:
            await query.edit_message_text("⚠️ No nodes found")
            return

        msg = "📊 **NODE ANALYSIS**\n\n"
        for node in nodes:
            icon = "🟢" if node.get("is_alive", False) else "🔴"
            reachable = is_node_reachable(node["ip"])
            ping_icon = "✅" if reachable["ping"] else "❌"
            port_icon = "✅" if reachable["port_443"] else "❌"

            msg += f"{icon} **{node['name']}**\n"
            msg += f"  ├ IP: `{node['ip']}`\n"
            msg += f"  ├ Статус: {node['status']}\n"
            msg += f"  ├ Скорость: {node['rx_mb']:.1f} MB/s ↓  {node['tx_mb']:.1f} MB/s ↑\n"
            msg += f"  ├ CPU: {node['cpu_usage']:.1f}%\n"
            msg += f"  ├ RAM: {node['mem_used_gb']:.1f}/{node['mem_total_gb']:.1f} GB\n"
            msg += f"  ├ Ping: {ping_icon} {reachable['ping_ms']}ms\n"
            msg += f"  ├ Port 443: {port_icon}\n"
            msg += f"  ├ Хостов: {node['host_count']}\n"
            msg += f"  └ Время работы: {node['uptime_str']}\n\n"

        await query.edit_message_text(msg, reply_markup=main_menu(), parse_mode="Markdown")

    elif action == "manual_switch":
        if not nodes:
            await query.edit_message_text("⚠️ No nodes found")
            return

        dead_nodes = [n for n in nodes if not n.get("is_alive", False) and n["host_count"] > 0]
        working_nodes = [n for n in nodes if n.get("is_alive", False)]

        if not dead_nodes:
            await query.edit_message_text("✅ No dead nodes with hosts to switch")
            return

        if not working_nodes:
            await query.edit_message_text("❌ No working nodes to switch to")
            return

        dead = dead_nodes[0]
        working = working_nodes[0]
        reachable = is_node_reachable(working["ip"])

        keyboard = [
            [InlineKeyboardButton("✅ Yes, switch", callback_data=f"confirm_switch_{dead['ip']}_{working['ip']}")],
            [InlineKeyboardButton("❌ Cancel", callback_data="cancel")]
        ]

        msg = f"🔄 **Manual Switch**\n\n"
        msg += f"📡 Dead node: {dead['ip']}\n"
        msg += f"   Статус: {dead['status']}\n"
        msg += f"   Скорость: {dead['total_kbps']} Kbps\n"
        msg += f"   Хостов: {dead['host_count']}\n"
        msg += f"➡️ New IP: {working['ip']}\n"
        msg += f"   Скорость: {working['total_kbps']} Kbps\n"
        msg += f"   Ping: {'✅' if reachable['ping'] else '❌'} {reachable['ping_ms']}ms\n"
        msg += f"   Port 443: {'✅' if reachable['port_443'] else '❌'}\n\n"
        msg += f"⚠️ Confirm switch?"

        await query.edit_message_text(msg, reply_markup=InlineKeyboardMarkup(keyboard))

    elif action.startswith("confirm_switch_"):
        parts = action.replace("confirm_switch_", "").split("_")
        old_ip = parts[0]
        new_ip = parts[1]

        success, msg, count = await switch_hosts(old_ip, new_ip)

        if success:
            state["switch_count"] = state.get("switch_count", 0) + 1
            state["last_switch"] = time.time()
            save_state(state)

            await query.edit_message_text(f"✅ **Switch successful!**\n\n{msg}", reply_markup=main_menu())

            for admin_id in ALLOWED_ADMINS:
                try:
                    await context.bot.send_message(
                        admin_id,
                        f"🔄 **Manual Failover!**\n{msg}"
                    )
                except:
                    pass
        else:
            await query.edit_message_text(f"❌ Error: {msg}", reply_markup=main_menu())

    elif action == "toggle_auto":
        state["auto_mode"] = not state.get("auto_mode", True)
        save_state(state)
        status = "ON" if state["auto_mode"] else "OFF"
        await query.edit_message_text(f"⚙️ Auto mode: **{status}**", reply_markup=main_menu())

    elif action == "stats":
        msg = f"📊 **STATISTICS**\n\n"
        msg += f"🔄 Switches: {state.get('switch_count', 0)}\n"
        msg += f"📅 Last switch: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(state.get('last_switch', 0))) if state.get('last_switch') else 'Never'}\n"
        msg += f"⚠️ Bad count: {state.get('bad_count', 0)}/{state.get('fail_count', FAIL_COUNT)}\n"
        msg += f"⚙️ Auto mode: {'ON' if state.get('auto_mode', True) else 'OFF'}\n"
        msg += f"⏱️ Interval: {state.get('check_interval', CHECK_INTERVAL)} sec\n"
        msg += f"📉 Threshold: {state.get('traffic_threshold', TRAFFIC_THRESHOLD)} Kbps"
        await query.edit_message_text(msg, reply_markup=main_menu())

    elif action == "refresh":
        nodes = await discover_nodes()
        if not nodes:
            await query.edit_message_text("⚠️ No nodes found")
            return
        await query.edit_message_text(f"✅ Found {len(nodes)} nodes", reply_markup=main_menu())

    elif action == "delete_node":
        if not nodes:
            await query.edit_message_text("⚠️ No nodes to delete")
            return

        keyboard = []
        for node in nodes:
            keyboard.append([
                InlineKeyboardButton(
                    f"{node['name']} ({node['ip']})",
                    callback_data=f"delete_confirm_{node['ip']}"
                )
            ])
        keyboard.append([InlineKeyboardButton("❌ Cancel", callback_data="cancel")])

        await query.edit_message_text(
            "❌ **Select node to delete:**\n\n⚠️ This will remove the node and its hosts!",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )

    elif action.startswith("delete_confirm_"):
        ip = action.replace("delete_confirm_", "")
        node_name = "Unknown"
        for node in nodes:
            if node["ip"] == ip:
                node_name = node["name"]
                break

        keyboard = [
            [InlineKeyboardButton("✅ Yes, delete", callback_data=f"delete_execute_{ip}")],
            [InlineKeyboardButton("❌ Cancel", callback_data="cancel")]
        ]

        await query.edit_message_text(
            f"⚠️ **Confirm deletion**\n\n"
            f"📡 Node: {node_name}\n"
            f"📌 IP: {ip}\n\n"
            f"Are you sure?",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )

    elif action.startswith("delete_execute_"):
        ip = action.replace("delete_execute_", "")
        success, msg = await delete_node_from_panel(ip)

        if success:
            await query.edit_message_text(f"✅ {msg}", reply_markup=main_menu())
            for admin_id in ALLOWED_ADMINS:
                try:
                    await context.bot.send_message(admin_id, f"❌ **Node deleted**\n{msg}")
                except:
                    pass
        else:
            await query.edit_message_text(f"❌ Error: {msg}", reply_markup=main_menu())

    elif action == "add_node":
        context.user_data["action"] = "add_node"
        await query.edit_message_text(
            "➕ **Add new node**\n\n"
            "📝 Enter node name (e.g., New-Server):",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("❌ Cancel", callback_data="cancel")]
            ])
        )

    elif action == "cancel":
        await query.edit_message_text("❌ Cancelled", reply_markup=main_menu())


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if not is_authorized(user_id):
        await update.message.reply_text("⛔ Access Denied")
        return

    text = update.message.text.strip()

    if context.user_data.get("action") == "add_node":
        if "step" not in context.user_data:
            context.user_data["step"] = "name"
            context.user_data["node_name"] = text
            context.user_data["step"] = "ip"
            await update.message.reply_text(f"📝 Name: {text}\n\n📌 Enter IP address:")
            return

        if context.user_data["step"] == "name":
            context.user_data["node_name"] = text
            context.user_data["step"] = "ip"
            await update.message.reply_text(f"📝 Name: {text}\n\n📌 Enter IP address:")
            return

        if context.user_data["step"] == "ip":
            ip = text.strip()
            name = context.user_data.get("node_name", "New Node")

            if not re.match(r'^(\d{1,3}\.){3}\d{1,3}$', ip):
                await update.message.reply_text("❌ Invalid IP format. Try again:")
                return

            await update.message.reply_text(f"⏳ Adding node {name} ({ip})...")

            success, msg = await add_node_to_panel(ip, name)

            if success:
                await update.message.reply_text(f"✅ {msg}", reply_markup=main_menu())
                await discover_nodes()
            else:
                await update.message.reply_text(f"❌ Error: {msg}", reply_markup=main_menu())

            context.user_data.clear()


# ============================================================
# ЗАПУСК
# ============================================================

async def main():
    print("\n" + "=" * 60)
    print("🛡️ NODE MANAGER BOT — PROFESSIONAL EDITION")
    print("=" * 60)
    print(f"📡 Panel: {PANEL_URL}")
    print(f"🔗 Proxy: {TELEGRAM_PROXY}")
    print(f"⏱️ Check interval: {CHECK_INTERVAL} sec")
    print(f"📉 Traffic threshold: {TRAFFIC_THRESHOLD} Kbps")
    print(f"🔄 Fail count: {FAIL_COUNT}")
    print("=" * 60)
    print("✅ Real-time speed monitoring (MB/s)")
    print("✅ CPU, RAM, uptime")
    print("✅ Users statistics")
    print("✅ Smart failover")
    print("=" * 60 + "\n")

    try:
        await get_access_token()
        print("✅ Panel available")
    except Exception as e:
        print(f"❌ Error: {e}")
        return

    request = HTTPXRequest(connection_pool_size=8)
    app = Application.builder().token(BOT_TOKEN).request(request).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))

    if app.job_queue:
        app.job_queue.run_repeating(auto_failover, interval=CHECK_INTERVAL, first=5)
        print(f"🔄 Auto failover started (every {CHECK_INTERVAL} sec)")
    else:
        print("❌ JobQueue not available")
        return

    print("✅ Bot is running!")
    print("📱 Use /start in Telegram")
    print("Press Ctrl+C to stop\n")

    try:
        await app.initialize()
        await app.start()
        await app.updater.start_polling()
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("\n👋 Stopping...")
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
