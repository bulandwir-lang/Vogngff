#!/usr/bin/env python3
"""
Patrick Ads Bot - ULTRA OPTIMIZED Version
Optimized for 3000+ concurrent users
Offline replies sent from user's own account
FIXED VERSION - All errors corrected
"""

import asyncio
import logging
import logging.handlers
import sqlite3
import re
import random
import json
import io
import zipfile
import shutil
from datetime import datetime, timedelta
from telethon import TelegramClient, events, types, Button
from telethon.tl.functions.account import UpdateProfileRequest
from telethon.tl.functions.messages import SendReactionRequest
from telethon.tl.functions.channels import GetParticipantRequest
from telethon.tl.types import (
    ReactionEmoji, ChannelParticipantBanned, ChannelParticipantLeft,
    MessageEntityMention, MessageEntityMentionName
)
from telethon.errors import (
    FloodWaitError, PhoneCodeInvalidError, PhoneCodeExpiredError,
    UserNotParticipantError, ChatAdminRequiredError
)
import os
import time
from functools import lru_cache
from contextlib import contextmanager
import threading
from concurrent.futures import ThreadPoolExecutor
import gc

# ============ CONFIGURATION ============
ADMIN_ID = 5487009658
BOT_TOKEN = '8660847925:AAHfQo4EtIexsHHs0JN1wwdVtx-76j9vHXQ'
MAIN_API_ID = 33418231
MAIN_API_HASH = 'f9344b67cedaf68c40b331d5f8a5a5ef'

DB_PATH = 'matxoadsbot.db'

# ============ PERFORMANCE SETTINGS FOR 3000+ USERS ============
DB_POOL_SIZE = 50
DB_CACHE_SIZE = 500000
CACHE_TTL = 600
BATCH_SIZE = 500
MAX_CONNECTIONS = 100
MAX_WORKERS = 20
MEMORY_LIMIT = 0.8

# Create folders
folders = ['Accounts', 'Mat', 'Msg', 'Patrick', 'media', 'backups', 'logs']
for folder in folders:
    os.makedirs(folder, exist_ok=True)

# ============ FIXED LOGGING ============
try:
    log_handler = logging.handlers.RotatingFileHandler(
        'logs/matxoadsbot.log',
        maxBytes=52428800,
        backupCount=5
    )
except Exception:
    log_handler = logging.FileHandler('logs/matxoadsbot.log')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        log_handler,
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ============ CONNECTION POOL (OPTIMIZED) ============
class ConnectionPool:
    """Thread-safe SQLite connection pool optimized for 3000+ users"""
    
    def __init__(self, db_path, pool_size=50):
        self.db_path = db_path
        self.pool_size = pool_size
        self._pool = []
        self._lock = threading.Lock()
        self._created = 0
        self._max_created = pool_size * 2
    
    def _init_connection_optimized(self, conn):
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute(f"PRAGMA cache_size={DB_CACHE_SIZE}")
            conn.execute("PRAGMA temp_store=MEMORY")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA mmap_size=536870912")
            conn.execute("PRAGMA page_size=4096")
            conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
            conn.execute("PRAGMA optimize")
            conn.execute("PRAGMA query_only=0")
        except Exception:
            pass
        return conn
    
    def get_connection(self):
        with self._lock:
            if self._pool:
                conn = self._pool.pop()
                try:
                    conn.execute("SELECT 1")
                    return conn
                except Exception:
                    pass
            
            if self._created >= self._max_created:
                time.sleep(0.1)
                return self.get_connection()
            
            conn = sqlite3.connect(
                self.db_path,
                timeout=60,
                check_same_thread=False,
                isolation_level=None
            )
            
            self._init_connection_optimized(conn)
            self._created += 1
            return conn
    
    def return_connection(self, conn):
        if conn:
            with self._lock:
                if len(self._pool) < self.pool_size:
                    self._pool.append(conn)
                else:
                    try:
                        conn.close()
                        self._created -= 1
                    except Exception:
                        pass
    
    def execute(self, query, params=None, commit=True):
        conn = self.get_connection()
        try:
            cursor = conn.cursor()
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            
            if commit:
                conn.commit()
            
            return cursor.fetchall()
        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            raise e
        finally:
            self.return_connection(conn)
    
    def executemany(self, query, params_list):
        if not params_list:
            return 0
        
        chunk_size = 1000
        total = 0
        
        for i in range(0, len(params_list), chunk_size):
            chunk = params_list[i:i+chunk_size]
            conn = self.get_connection()
            try:
                cursor = conn.cursor()
                cursor.executemany(query, chunk)
                conn.commit()
                total += cursor.rowcount
            except Exception as e:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise e
            finally:
                self.return_connection(conn)
        
        return total
    
    def execute_script(self, script):
        conn = self.get_connection()
        try:
            cursor = conn.cursor()
            cursor.executescript(script)
            conn.commit()
        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            raise e
        finally:
            self.return_connection(conn)

# ============ CACHE SYSTEM (OPTIMIZED) ============
class FastCache:
    def __init__(self, ttl=600, max_size=50000):
        self.cache = {}
        self.ttl = ttl
        self.max_size = max_size
        self.hits = 0
        self.misses = 0
        self._lock = threading.Lock()
        self._last_cleanup = time.time()
    
    def get(self, key):
        with self._lock:
            if key in self.cache:
                value, timestamp = self.cache[key]
                if time.time() - timestamp < self.ttl:
                    self.hits += 1
                    return value
                del self.cache[key]
            self.misses += 1
            return None
    
    def set(self, key, value):
        with self._lock:
            if len(self.cache) >= self.max_size:
                items = sorted(self.cache.items(), key=lambda x: x[1][1])
                for k, _ in items[:len(self.cache) // 5]:
                    del self.cache[k]
            
            self.cache[key] = (value, time.time())
            
            if time.time() - self._last_cleanup > 300:
                self._cleanup()
    
    def _cleanup(self):
        now = time.time()
        expired = [k for k, (v, t) in self.cache.items() if now - t > self.ttl]
        for k in expired:
            del self.cache[k]
        self._last_cleanup = now
    
    def delete(self, key):
        with self._lock:
            if key in self.cache:
                del self.cache[key]
    
    def clear(self):
        with self._lock:
            self.cache.clear()
            self.hits = 0
            self.misses = 0
    
    def get_stats(self):
        total = self.hits + self.misses
        hit_rate = (self.hits / total * 100) if total > 0 else 0
        return {
            'hits': self.hits,
            'misses': self.misses,
            'hit_rate': hit_rate,
            'size': len(self.cache)
        }

# ============ GLOBAL INSTANCES ============
db_pool = ConnectionPool(DB_PATH, DB_POOL_SIZE)
cache = FastCache(CACHE_TTL, max_size=50000)

# ============ MEMORY MONITOR ============
class MemoryMonitor:
    def __init__(self, threshold=0.8):
        self.threshold = threshold
        self._last_gc = time.time()
    
    def check(self):
        try:
            import psutil
            process = psutil.Process()
            memory_percent = process.memory_percent()
            
            if memory_percent > self.threshold:
                gc.collect()
                return True
        except Exception:
            if time.time() - self._last_gc > 300:
                gc.collect()
                self._last_gc = time.time()
        return False

memory_monitor = MemoryMonitor(MEMORY_LIMIT)

# ============ MAIN BOT CLASS ============
class PatrickAdsBot:
    def __init__(self):
        self.bot = None
        self.active_sessions = {}
        self.user_sessions = {}
        self.pending_verification = {}
        self.waiting_for_otp = {}
        self.campaign_tasks = {}
        self.campaign_data = {}
        
        # Userbot clients for offline/auto-reply (keyed by account_id)
        self.userbot_clients = {}
        
        # Auto-Reply Settings
        self.auto_reply_enabled = {}
        self.mention_reply_enabled = {}
        self.dm_reply_enabled = {}
        self.reply_to_all_enabled = {}
        
        # Offline/Away Mode Settings
        self.offline_mode_enabled = {}
        self.offline_message = {}
        
        # Force Join Settings
        self.force_join_enabled = True
        self.force_join_channel_id = None
        self.force_join_invite_link = None
        self.force_join_channel = None
        self.force_join_link = None
        self.force_join_type = 'private'
        
        # Maintenance / user limit
        self.maintenance_mode = False
        self.max_users = 5000
        
        # Bot Branding
        self.bot_name = "Patrick Ads Bot"
        self.bot_tag = "@PatrickAdsbot"
        self.bio_text = "Powered by @PatrickAdsbot"
        
        # Photo paths
        self.accounts_photo = "Accounts/accounts.jpg"
        self.mat_photo = "Mat/mat.jpg"
        self.msg_photo = "Msg/msg.jpg"
        self.patrick_photo = "Patrick/patrick.jpg"
        
        # Photo Settings
        self.photo_settings = {}
        
        # API credentials cache
        self.api_credentials_list = []
        self._api_cred_index = 0
        
        # Batch queue
        self.batch_queue = []
        self.batch_lock = threading.Lock()
        
        # Rate limiting
        self.rate_limits = {}
        self.rate_limit_lock = threading.Lock()
        
        # Background tasks flag
        self.background_task = None
        
        # Thread pool for async operations
        self.executor = ThreadPoolExecutor(max_workers=MAX_WORKERS)
        
        # Stats
        self.total_requests = 0
        self.total_errors = 0
        
        # Initialize
        self.init_database()
        self.create_indexes()
        self.load_settings()
        self.load_photo_settings()
        self.load_auto_reply_settings()
        self.load_offline_settings()
        self.load_api_credentials()
        
        logger.info("Ultra-optimized bot initialized for 3000+ users")
    
    # ============ DATABASE INIT ============
    
    def init_database(self):
        try:
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    created_at TIMESTAMP,
                    last_active TIMESTAMP
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS accounts (
                    account_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    phone TEXT,
                    session_name TEXT,
                    original_name TEXT,
                    original_bio TEXT,
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP,
                    last_used TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS targets (
                    target_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    target_type TEXT,
                    target_link TEXT,
                    target_name TEXT,
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    message_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    content TEXT,
                    media_type TEXT,
                    media_path TEXT,
                    created_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS campaigns (
                    campaign_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    account_id INTEGER,
                    message_id INTEGER,
                    target_id INTEGER,
                    delay_seconds INTEGER,
                    status TEXT,
                    total_sent INTEGER DEFAULT 0,
                    created_at TIMESTAMP,
                    started_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id),
                    FOREIGN KEY (account_id) REFERENCES accounts (account_id),
                    FOREIGN KEY (message_id) REFERENCES messages (message_id),
                    FOREIGN KEY (target_id) REFERENCES targets (target_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS campaign_logs (
                    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    campaign_id INTEGER,
                    target TEXT,
                    status TEXT,
                    error TEXT,
                    sent_at TIMESTAMP,
                    FOREIGN KEY (campaign_id) REFERENCES campaigns (campaign_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS bot_settings (
                    setting_key TEXT PRIMARY KEY,
                    setting_value TEXT,
                    updated_at TIMESTAMP
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS photo_settings (
                    section TEXT PRIMARY KEY,
                    photo_path TEXT,
                    is_enabled BOOLEAN DEFAULT 1,
                    updated_at TIMESTAMP
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS auto_reply_settings (
                    user_id INTEGER PRIMARY KEY,
                    enabled BOOLEAN DEFAULT 0,
                    mention_enabled BOOLEAN DEFAULT 1,
                    dm_enabled BOOLEAN DEFAULT 1,
                    reply_to_all BOOLEAN DEFAULT 0,
                    created_at TIMESTAMP,
                    updated_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS auto_reply_messages (
                    reply_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    message TEXT,
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS auto_reply_keywords (
                    keyword_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER,
                    keyword TEXT,
                    reply_id INTEGER,
                    created_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id),
                    FOREIGN KEY (reply_id) REFERENCES auto_reply_messages (reply_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS offline_settings (
                    user_id INTEGER PRIMARY KEY,
                    enabled BOOLEAN DEFAULT 0,
                    message TEXT,
                    created_at TIMESTAMP,
                    updated_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id)
                )
            """)
            
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS admin_account_access (
                    access_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    account_id INTEGER,
                    admin_id INTEGER,
                    granted_at TIMESTAMP,
                    expires_at TIMESTAMP,
                    FOREIGN KEY (account_id) REFERENCES accounts (account_id)
                )
            """)
            
            # ============ NEW: Multiple API credentials table ============
            db_pool.execute("""
                CREATE TABLE IF NOT EXISTS api_credentials (
                    cred_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    label TEXT,
                    api_id INTEGER NOT NULL,
                    api_hash TEXT NOT NULL,
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP
                )
            """)
            
            default_settings = [
                ('force_join_enabled', 'true'),
                ('force_join_channel_id', ''),
                ('force_join_invite_link', ''),
                ('force_join_channel', ''),
                ('force_join_link', ''),
                ('force_join_type', 'private'),
                ('maintenance_mode', 'false'),
                ('max_users', '5000')
            ]
            
            for key, value in default_settings:
                db_pool.execute("""
                    INSERT OR IGNORE INTO bot_settings (setting_key, setting_value, updated_at)
                    VALUES (?, ?, CURRENT_TIMESTAMP)
                """, (key, value))
            
            default_photos = [
                ('main_menu', self.patrick_photo, 1),
                ('accounts', self.accounts_photo, 1),
                ('messages', self.msg_photo, 1),
                ('campaigns', self.mat_photo, 1),
                ('dashboard', self.patrick_photo, 1),
                ('help', self.patrick_photo, 1),
                ('settings', self.patrick_photo, 1)
            ]
            
            for section, path, enabled in default_photos:
                db_pool.execute("""
                    INSERT OR IGNORE INTO photo_settings (section, photo_path, is_enabled, updated_at)
                    VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                """, (section, path, enabled))
            
            logger.info("Database initialized for 3000+ users")
        except Exception as e:
            logger.error(f"Database init error: {e}")
    
    def create_indexes(self):
        try:
            indexes = [
                "CREATE INDEX IF NOT EXISTS idx_accounts_user_id ON accounts(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_accounts_active ON accounts(is_active)",
                "CREATE INDEX IF NOT EXISTS idx_accounts_phone ON accounts(phone)",
                "CREATE INDEX IF NOT EXISTS idx_accounts_created ON accounts(created_at)",
                "CREATE INDEX IF NOT EXISTS idx_targets_user_id ON targets(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_targets_active ON targets(is_active)",
                "CREATE INDEX IF NOT EXISTS idx_messages_user_id ON messages(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at)",
                "CREATE INDEX IF NOT EXISTS idx_campaigns_user_id ON campaigns(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_campaigns_status ON campaigns(status)",
                "CREATE INDEX IF NOT EXISTS idx_campaigns_account ON campaigns(account_id)",
                "CREATE INDEX IF NOT EXISTS idx_campaigns_user_status ON campaigns(user_id, status)",
                "CREATE INDEX IF NOT EXISTS idx_campaigns_created ON campaigns(created_at)",
                "CREATE INDEX IF NOT EXISTS idx_logs_campaign ON campaign_logs(campaign_id)",
                "CREATE INDEX IF NOT EXISTS idx_logs_sent_at ON campaign_logs(sent_at)",
                "CREATE INDEX IF NOT EXISTS idx_users_created ON users(created_at)",
                "CREATE INDEX IF NOT EXISTS idx_users_last_active ON users(last_active)",
                "CREATE INDEX IF NOT EXISTS idx_auto_reply_user ON auto_reply_settings(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_ar_messages_user ON auto_reply_messages(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_ar_keywords_user ON auto_reply_keywords(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_ar_keywords_keyword ON auto_reply_keywords(keyword)",
                "CREATE INDEX IF NOT EXISTS idx_offline_user ON offline_settings(user_id)",
                "CREATE INDEX IF NOT EXISTS idx_admin_access_account ON admin_account_access(account_id)",
                "CREATE INDEX IF NOT EXISTS idx_admin_access_admin ON admin_account_access(admin_id)",
                "CREATE INDEX IF NOT EXISTS idx_api_creds_active ON api_credentials(is_active)"
            ]
            
            for index in indexes:
                try:
                    db_pool.execute(index)
                except Exception:
                    pass
            
            try:
                db_pool.execute("CREATE INDEX IF NOT EXISTS idx_campaigns_user_status_created ON campaigns(user_id, status, created_at)")
                db_pool.execute("CREATE INDEX IF NOT EXISTS idx_accounts_user_active ON accounts(user_id, is_active)")
            except Exception:
                pass
            
            logger.info("Optimized indexes created for 3000+ users")
        except Exception as e:
            logger.error(f"Index creation error: {e}")
    
    # ============ LOAD SETTINGS ============
    
    def load_settings(self):
        try:
            result = db_pool.execute("SELECT setting_key, setting_value FROM bot_settings")
            for key, value in result:
                if key == 'force_join_enabled':
                    self.force_join_enabled = value.lower() == 'true'
                elif key == 'force_join_channel_id':
                    self.force_join_channel_id = int(value) if value else None
                elif key == 'force_join_invite_link':
                    self.force_join_invite_link = value if value else None
                elif key == 'force_join_channel':
                    self.force_join_channel = value if value else None
                elif key == 'force_join_link':
                    self.force_join_link = value if value else None
                elif key == 'force_join_type':
                    self.force_join_type = value if value else 'private'
                elif key == 'maintenance_mode':
                    self.maintenance_mode = value.lower() == 'true'
                elif key == 'max_users':
                    self.max_users = int(value) if value else 5000
            
            logger.info("Settings loaded")
        except Exception as e:
            logger.error(f"Error loading settings: {e}")
    
    def save_setting(self, key, value):
        try:
            db_pool.execute("""
                UPDATE bot_settings 
                SET setting_value = ?, updated_at = CURRENT_TIMESTAMP
                WHERE setting_key = ?
            """, (str(value), key))
            self.load_settings()
            return True
        except Exception as e:
            logger.error(f"Error saving setting {key}: {e}")
            return False
    
    def load_photo_settings(self):
        try:
            result = db_pool.execute("SELECT section, photo_path, is_enabled FROM photo_settings")
            for section, path, enabled in result:
                self.photo_settings[section] = {
                    'path': path,
                    'enabled': bool(enabled)
                }
        except Exception as e:
            logger.error(f"Error loading photo settings: {e}")
    
    def load_auto_reply_settings(self):
        try:
            result = db_pool.execute("""
                SELECT user_id, enabled, mention_enabled, dm_enabled, reply_to_all 
                FROM auto_reply_settings
            """)
            
            for user_id, enabled, mention_enabled, dm_enabled, reply_to_all in result:
                self.auto_reply_enabled[user_id] = bool(enabled)
                self.mention_reply_enabled[user_id] = bool(mention_enabled)
                self.dm_reply_enabled[user_id] = bool(dm_enabled)
                self.reply_to_all_enabled[user_id] = bool(reply_to_all)
            
            logger.info(f"Loaded auto-reply settings for {len(result)} users")
        except Exception as e:
            logger.error(f"Error loading auto-reply settings: {e}")
    
    def load_offline_settings(self):
        try:
            result = db_pool.execute("""
                SELECT user_id, enabled, message FROM offline_settings
            """)
            
            for user_id, enabled, message in result:
                self.offline_mode_enabled[user_id] = bool(enabled)
                if message:
                    self.offline_message[user_id] = message
            
            logger.info(f"Loaded offline settings for {len(result)} users")
        except Exception as e:
            logger.error(f"Error loading offline settings: {e}")
    
    # ============ LOAD API CREDENTIALS ============
    
    def load_api_credentials(self):
        """Load all active API credentials from DB"""
        try:
            result = db_pool.execute(
                "SELECT api_id, api_hash, label FROM api_credentials WHERE is_active = 1 ORDER BY cred_id"
            )
            self.api_credentials_list = [(row[0], row[1], row[2] or '') for row in result]
            logger.info(f"Loaded {len(self.api_credentials_list)} API credential(s)")
        except Exception as e:
            logger.error(f"Error loading API credentials: {e}")
            self.api_credentials_list = []
    
    def get_api_credentials(self):
        """Return (api_id, api_hash) cycling through available credentials, fallback to MAIN"""
        if self.api_credentials_list:
            self._api_cred_index = (self._api_cred_index + 1) % len(self.api_credentials_list)
            cred = self.api_credentials_list[self._api_cred_index]
            return cred[0], cred[1]
        return MAIN_API_ID, MAIN_API_HASH
    
    # ============ BACKGROUND TASKS ============
    
    async def background_tasks(self):
        while True:
            try:
                await asyncio.sleep(60)
                
                with self.batch_lock:
                    if self.batch_queue:
                        batch = self.batch_queue[:BATCH_SIZE]
                        self.batch_queue = self.batch_queue[BATCH_SIZE:]
                        
                        if batch:
                            try:
                                for i in range(0, len(batch), 500):
                                    chunk = batch[i:i+500]
                                    db_pool.executemany(
                                        "INSERT INTO campaign_logs (campaign_id, target, status, sent_at) VALUES (?, ?, ?, ?)",
                                        chunk
                                    )
                            except Exception as e:
                                logger.error(f"Batch processing error: {e}")
                
                now = time.time()
                to_remove = []
                for session_id, client in self.active_sessions.items():
                    if hasattr(client, 'last_used'):
                        if now - client.last_used > 600:
                            to_remove.append(session_id)
                
                for session_id in to_remove:
                    try:
                        await self.active_sessions[session_id].disconnect()
                    except Exception:
                        pass
                    del self.active_sessions[session_id]
                
                with self.rate_limit_lock:
                    now = time.time()
                    for key in list(self.rate_limits.keys()):
                        self.rate_limits[key] = [t for t in self.rate_limits[key] if now - t < 3600]
                        if not self.rate_limits[key]:
                            del self.rate_limits[key]
                
                memory_monitor.check()
                
                try:
                    cutoff = datetime.now() - timedelta(days=30)
                    db_pool.execute(
                        "DELETE FROM campaign_logs WHERE sent_at < ?",
                        (cutoff,)
                    )
                except Exception:
                    pass
                
                try:
                    db_pool.execute(
                        "UPDATE users SET last_active = CURRENT_TIMESTAMP WHERE last_active IS NULL OR last_active < datetime('now', '-1 day')"
                    )
                except Exception:
                    pass
                
            except Exception as e:
                logger.error(f"Background task error: {e}")
    
    def add_to_batch(self, campaign_id, target, status):
        with self.batch_lock:
            self.batch_queue.append((campaign_id, target, status, datetime.now()))
    
    # ============ CACHED QUERIES ============
    
    def get_user_stats_cached(self, user_id):
        cache_key = f"stats_{user_id}"
        cached = cache.get(cache_key)
        if cached:
            return cached
        
        result = db_pool.execute("""
            SELECT 
                (SELECT COUNT(*) FROM accounts WHERE user_id = ? AND is_active = 1) as accounts,
                (SELECT COUNT(*) FROM messages WHERE user_id = ?) as messages,
                (SELECT COUNT(*) FROM targets WHERE user_id = ? AND is_active = 1) as targets,
                (SELECT COUNT(*) FROM campaigns WHERE user_id = ? AND status = 'running') as active_campaigns,
                (SELECT COUNT(*) FROM campaigns WHERE user_id = ? AND status = 'completed') as completed_campaigns,
                (SELECT COALESCE(SUM(total_sent), 0) FROM campaigns WHERE user_id = ?) as total_sent
        """, (user_id, user_id, user_id, user_id, user_id, user_id))
        
        if result:
            stats = {
                'accounts': result[0][0] or 0,
                'messages': result[0][1] or 0,
                'targets': result[0][2] or 0,
                'active_campaigns': result[0][3] or 0,
                'completed_campaigns': result[0][4] or 0,
                'total_sent': result[0][5] or 0
            }
            cache.set(cache_key, stats)
            return stats
        
        return {
            'accounts': 0,
            'messages': 0,
            'targets': 0,
            'active_campaigns': 0,
            'completed_campaigns': 0,
            'total_sent': 0
        }
    
    def clear_user_cache(self, user_id):
        cache.delete(f"stats_{user_id}")
        cache.delete(f"campaigns_{user_id}")
        cache.delete(f"accounts_{user_id}")
        cache.delete(f"messages_{user_id}")
    
    # ============ RATE LIMITING ============
    
    async def check_rate_limit(self, user_id, action, limit=10, window=60):
        key = f"{user_id}_{action}"
        now = time.time()
        
        with self.rate_limit_lock:
            if key not in self.rate_limits:
                self.rate_limits[key] = []
            
            self.rate_limits[key] = [t for t in self.rate_limits[key] if now - t < window]
            
            if len(self.rate_limits[key]) >= limit:
                return False
            
            self.rate_limits[key].append(now)
            return True
    
    # ============ MESSAGE FORMATTING ============
    
    def format_quote(self, text, author=None, title=None):
        quote = ""
        if title:
            quote += f"**{title}**\n"
        if author:
            quote += f"┌─ {author}\n"
        quote += f"└─ {text}"
        return quote
    
    def format_success(self, text):
        return f"✅ **{text}**"
    
    def format_error(self, text):
        return f"❌ **{text}**"
    
    def format_info(self, text):
        return f"ℹ️ **{text}**"
    
    def format_warning(self, text):
        return f"⚠️ **{text}**"
    
    # ============ ACCOUNT PROFILE ============
    
    async def update_account_profile(self, client):
        try:
            me = await client.get_me()
            first_name = me.first_name or ""
            last_name = me.last_name or ""
            
            try:
                await client(UpdateProfileRequest(about=self.bio_text))
            except Exception:
                pass
            
            if last_name:
                try:
                    await client(UpdateProfileRequest(last_name=f"{last_name} {self.bot_tag}"))
                except Exception:
                    pass
            else:
                try:
                    await client(UpdateProfileRequest(first_name=f"{first_name} {self.bot_tag}"))
                except Exception:
                    pass
            
            return True
        except Exception as e:
            logger.error(f"Profile update error: {e}")
            return False
    
    async def revert_account_profile(self, client):
        try:
            me = await client.get_me()
            if not me:
                return False
            first_name = me.first_name or ""
            last_name = me.last_name or ""
            
            if last_name and self.bot_tag in last_name:
                new_last_name = last_name.replace(f" {self.bot_tag}", "").replace(self.bot_tag, "")
                try:
                    await client(UpdateProfileRequest(last_name=new_last_name))
                except Exception:
                    pass
            
            if first_name and self.bot_tag in first_name:
                new_first_name = first_name.replace(f" {self.bot_tag}", "").replace(self.bot_tag, "")
                try:
                    await client(UpdateProfileRequest(first_name=new_first_name))
                except Exception:
                    pass
            
            try:
                await client(UpdateProfileRequest(about=""))
            except Exception:
                pass
            
            return True
        except Exception as e:
            logger.error(f"Revert profile error: {e}")
            return False
    
    # ============ PHOTO MANAGEMENT ============
    
    async def get_section_photo(self, section):
        if section in self.photo_settings:
            settings = self.photo_settings[section]
            if settings['enabled'] and settings['path'] and os.path.exists(settings['path']):
                return settings['path']
        return None
    
    async def send_with_photo(self, event, text, buttons, section="main_menu", custom_photo=None):
        try:
            photo_path = custom_photo or await self.get_section_photo(section)
            if photo_path and os.path.exists(photo_path):
                await event.reply(text, buttons=buttons, file=photo_path)
            else:
                await event.reply(text, buttons=buttons)
        except Exception as e:
            logger.error(f"Send with photo error: {e}")
            try:
                await event.reply(text, buttons=buttons)
            except Exception:
                pass
    
    async def edit_with_photo(self, event, text, buttons, section="main_menu", custom_photo=None):
        """Try to edit the existing message; fall back to reply for NewMessage events."""
        try:
            await event.edit(text, buttons=buttons)
        except Exception:
            try:
                await event.reply(text, buttons=buttons)
            except Exception as e:
                logger.error(f"Edit/reply with photo error: {e}")
    
    # ============ MESSAGE REACTIONS ============
    
    async def react_to_message(self, event):
        """React to a message using the correct Telethon API."""
        try:
            reactions = ["👀", "😊", "👍", "✨", "💫", "🔥", "⭐", "🌟", "❤️"]
            reaction = random.choice(reactions)
            await self.bot(SendReactionRequest(
                peer=event.chat_id,
                msg_id=event.message.id,
                big=False,
                reactions=[ReactionEmoji(emoticon=reaction)]
            ))
        except Exception:
            pass

    async def react_success_to(self, msg):
        try:
            reactions = ["🎉", "🔥", "✨", "⭐", "💫", "🌟", "❤️"]
            emoji = random.choice(reactions)
            await self.bot(SendReactionRequest(
                peer=msg.peer_id,
                msg_id=msg.id,
                big=True,
                reactions=[ReactionEmoji(emoticon=emoji)]
            ))
        except Exception:
            pass

    # ============ FORCE JOIN ============
    
    async def check_force_join(self, event):
        if not self.force_join_enabled:
            return True

        user_id = event.sender_id
        cache_key = f"fj_{user_id}"
        cached = cache.get(cache_key)
        if cached is not None:
            return cached

        try:
            channel = None
            if self.force_join_channel_id:
                channel = await self.bot.get_entity(self.force_join_channel_id)
            elif self.force_join_channel:
                channel = await self.bot.get_entity(self.force_join_channel)

            if channel is None:
                return True

            try:
                result = await self.bot(GetParticipantRequest(channel=channel, participant=user_id))
                if isinstance(result.participant, (ChannelParticipantBanned, ChannelParticipantLeft)):
                    cache.set(cache_key, False)
                    return False
                cache.set(cache_key, True)
                return True
            except (UserNotParticipantError, ChatAdminRequiredError):
                cache.set(cache_key, False)
                return False
            except Exception:
                return True
        except Exception as e:
            logger.error(f"Force join check error: {e}")

        return True
    
    async def force_join_prompt(self, event):
        channel_name = "Private Channel"
        if self.force_join_channel_id:
            try:
                channel = await self.bot.get_entity(self.force_join_channel_id)
                channel_name = channel.title or "Private Channel"
            except Exception:
                pass
        elif self.force_join_channel:
            channel_name = self.force_join_channel
        
        invite_link = self.force_join_invite_link or self.force_join_link or "No link set"
        
        keyboard = [
            [self.url_btn("📢 Join Channel", invite_link)],
            [self.success_btn("✅ I've Joined", "check_join")],
            [self.danger_btn("❌ Can't Join", "cannot_join")]
        ]
        
        text = self.format_quote(
            f"Join Our Channel to Continue!\n\n"
            f"🔗 {channel_name}\n\n"
            "Click the button below to join, then click 'I've Joined'!",
            author="📢 Required",
            title="Join Channel"
        )
        
        await event.reply(text, buttons=keyboard)
    
    # ============ USERBOT LISTENERS FOR OFFLINE/AUTO-REPLY ============
    
    async def setup_userbot_listener(self, account_id, session_name, user_id):
        """Set up a userbot listener for a specific account to handle offline/auto-reply."""
        try:
            client = self.userbot_clients.get(account_id)
            if not client or not client.is_connected():
                api_id, api_hash = self.get_api_credentials()
                client = TelegramClient(session_name, api_id, api_hash)
                await client.connect()
                if not await client.is_user_authorized():
                    logger.warning(f"Account {account_id} not authorized for userbot listener")
                    return
                self.userbot_clients[account_id] = client
            
            # Remove any existing handlers
            client.remove_event_handler(None)
            
            @client.on(events.NewMessage(incoming=True))
            async def userbot_message_handler(event):
                try:
                    # Only handle private (DM) messages
                    if not event.is_private:
                        return
                    
                    sender_id = event.sender_id
                    if not sender_id:
                        return
                    
                    # Rate limit per sender
                    rate_key = f"ul_{account_id}_{sender_id}"
                    last_reply = cache.get(rate_key)
                    if last_reply and time.time() - float(last_reply) < 300:
                        return
                    
                    replied = False
                    
                    # Offline reply
                    if self.offline_mode_enabled.get(user_id, False):
                        message = self.offline_message.get(
                            user_id,
                            "Hey! I'm currently offline right now. Drop your message and I'll get back to you as soon as I'm available. Thanks! 🙌\n\n🔹 @PatrickAdsbot"
                        )
                        if "@PatrickAdsbot" not in message and "PatrickAdsbot" not in message:
                            message += "\n\n🔹 @PatrickAdsbot"
                        
                        try:
                            sender = await event.get_sender()
                            sender_name = (sender.first_name or sender.username or "User") if sender else "User"
                            sender_username = (sender.username or "unknown") if sender else "unknown"
                            personalized = message.replace("{name}", sender_name).replace("{username}", sender_username)
                            if event.message.text:
                                personalized = personalized.replace("{message}", event.message.text[:100])
                            await event.reply(personalized)
                            cache.set(rate_key, str(time.time()))
                            replied = True
                            logger.info(f"Offline reply sent from account {account_id} to {sender_name}")
                        except Exception as e:
                            logger.error(f"Offline reply error from account {account_id}: {e}")
                    
                    # Auto-reply (only if not already replied by offline and auto-reply enabled)
                    if not replied and self.auto_reply_enabled.get(user_id, False):
                        if self.dm_reply_enabled.get(user_id, True):
                            messages_row = db_pool.execute(
                                "SELECT reply_id, message FROM auto_reply_messages WHERE user_id = ? AND is_active = 1 ORDER BY RANDOM() LIMIT 1",
                                (user_id,)
                            )
                            if messages_row:
                                reply_text = messages_row[0][1]
                                
                                # Check for keyword matches
                                if event.message.text:
                                    msg_lower = event.message.text.lower()
                                    kw_rows = db_pool.execute(
                                        "SELECT k.keyword, m.message FROM auto_reply_keywords k "
                                        "JOIN auto_reply_messages m ON k.reply_id = m.reply_id "
                                        "WHERE k.user_id = ? AND m.is_active = 1",
                                        (user_id,)
                                    )
                                    for keyword, kw_reply in kw_rows:
                                        if keyword in msg_lower:
                                            reply_text = kw_reply
                                            break
                                
                                try:
                                    sender = await event.get_sender()
                                    sender_name = (sender.first_name or sender.username or "User") if sender else "User"
                                    sender_username = (sender.username or "unknown") if sender else "unknown"
                                    reply_text = reply_text.replace("{name}", sender_name).replace("{username}", sender_username)
                                    if event.message.text:
                                        reply_text = reply_text.replace("{message}", event.message.text)
                                    await event.reply(reply_text)
                                    cache.set(rate_key, str(time.time()))
                                except Exception as e:
                                    logger.error(f"Auto-reply error from account {account_id}: {e}")
                
                except Exception as e:
                    logger.error(f"Userbot listener error for account {account_id}: {e}")
            
            logger.info(f"Userbot listener set up for account {account_id} (user {user_id})")
        except Exception as e:
            logger.error(f"Error setting up userbot listener for account {account_id}: {e}")
    
    async def setup_all_userbot_listeners(self):
        """Set up userbot listeners for all accounts that have offline/auto-reply enabled."""
        try:
            # Get all active accounts
            accounts = db_pool.execute(
                "SELECT account_id, session_name, user_id FROM accounts WHERE is_active = 1"
            )
            for account_id, session_name, user_id in accounts:
                offline_on = self.offline_mode_enabled.get(user_id, False)
                auto_on = self.auto_reply_enabled.get(user_id, False)
                if offline_on or auto_on:
                    try:
                        await self.setup_userbot_listener(account_id, session_name, user_id)
                    except Exception as e:
                        logger.error(f"Failed to set up listener for account {account_id}: {e}")
        except Exception as e:
            logger.error(f"Error setting up all userbot listeners: {e}")
    
    # ============ START BOT ============
    
    async def start(self):
        api_id, api_hash = MAIN_API_ID, MAIN_API_HASH
        self.bot = TelegramClient('patrickadsbot', api_id, api_hash)
        await self.bot.start(bot_token=BOT_TOKEN)
        
        me = await self.bot.get_me()
        logger.info(f"Bot started: @{me.username}")
        logger.info(f"Bot Name: {self.bot_name}")
        logger.info(f"Bot Tag: {self.bot_tag}")
        logger.info(f"Admin ID: {ADMIN_ID}")
        logger.info(f"Optimized for 3000+ users")
        
        self.background_task = asyncio.create_task(self.background_tasks())
        
        # Set up userbot listeners for accounts with offline/auto-reply
        asyncio.create_task(self.setup_all_userbot_listeners())
        
        @self.bot.on(events.NewMessage(pattern='/start'))
        async def start_handler(event):
            await self.handle_start(event)
        
        @self.bot.on(events.NewMessage(pattern='/help'))
        async def help_handler(event):
            await self.handle_help(event)
        
        @self.bot.on(events.NewMessage(pattern='/admin'))
        async def admin_handler(event):
            if event.sender_id == ADMIN_ID:
                await self.admin_panel(event, event.sender_id)
            else:
                await event.reply(self.format_error("⛔ Unauthorized!"))
        
        @self.bot.on(events.CallbackQuery)
        async def callback_handler(event):
            await self.handle_callback(event)
        
        @self.bot.on(events.NewMessage)
        async def message_handler(event):
            await self.handle_message(event)
        
        logger.info("Bot is running!")
        await self.bot.run_until_disconnected()
    
    # ============ BUTTON HELPERS ============
    
    def primary_btn(self, text, callback_data):
        return Button.inline(text, callback_data.encode(), style="primary")
    
    def success_btn(self, text, callback_data):
        return Button.inline(text, callback_data.encode(), style="success")
    
    def danger_btn(self, text, callback_data):
        return Button.inline(text, callback_data.encode(), style="danger")
    
    def neutral_btn(self, text, callback_data):
        return Button.inline(text, callback_data.encode())
    
    def url_btn(self, text, url):
        return Button.url(text, url)
    
    # ============ MAIN MENU ============
    
    async def handle_start(self, event):
        user_id = event.sender_id
        await self.register_user(user_id)
        
        if self.force_join_enabled:
            joined = await self.check_force_join(event)
            if not joined:
                await self.force_join_prompt(event)
                return
        
        keyboard = self.get_main_menu()
        
        welcome = self.format_quote(
            f"Welcome to {self.bot_name}! 🚀\n\n"
            "┏━━━━━━━━━━━━━━━━━━━━━━━┓\n"
            "┃   🚀 Advanced Bot      ┃\n"
            "┃   📢 Advertising Tool  ┃\n"
            "┗━━━━━━━━━━━━━━━━━━━━━━━┛\n\n"
            "**👨‍💻 Created by:** @cuddleneedd\n\n"
            "**📱 Quick Start:**\n"
            "1️⃣ Add phone number\n"
            "2️⃣ Verify OTP\n"
            "3️⃣ Add messages & targets\n"
            "4️⃣ Launch campaign!\n\n"
            f"🔹 {self.bot_tag}",
            author=self.bot_name,
            title="🌟 Welcome"
        )
        
        await self.send_with_photo(event, welcome, keyboard, section="main_menu")
    
    def get_main_menu(self):
        return [
            [self.primary_btn("📱 Add Account", "add_account")],
            [self.primary_btn("📝 Messages", "manage_messages"),
             self.primary_btn("🎯 Targets", "manage_targets")],
            [self.success_btn("⚡ Campaigns", "manage_campaigns"),
             self.primary_btn("⏱ Settings", "settings")],
            [self.primary_btn("📊 Dashboard", "dashboard"),
             self.danger_btn("❓ Help", "help")]
        ]
    
    async def register_user(self, user_id):
        try:
            user = await self.bot.get_entity(user_id)
            username = user.username or ""
            first_name = user.first_name or ""
            last_name = user.last_name or ""
            
            db_pool.execute("""
                INSERT OR IGNORE INTO users (user_id, username, first_name, last_name, created_at, last_active)
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            """, (user_id, username, first_name, last_name, datetime.now()))
            
            db_pool.execute("""
                UPDATE users SET last_active = CURRENT_TIMESTAMP WHERE user_id = ?
            """, (user_id,))
        except Exception as e:
            logger.error(f"Error registering user: {e}")
    
    # ============ HELP ============
    
    async def handle_help(self, event):
        user_id = event.sender_id
        await self.register_user(user_id)
        
        help_text = self.format_quote(
            "**Help Center**\n\n"
            "**📱 Account:** Add phone → Verify OTP\n\n"
            "**📝 Messages:** Create text/media\n\n"
            "**🎯 Targets:** Add groups/channels\n\n"
            "**⚡ Campaigns:** Select → Set delay → Start (unlimited)\n\n"
            f"**Support:** @cuddleneedd\n\n🔹 {self.bot_tag}",
            author="📚 Guide",
            title="Help Center"
        )
        
        keyboard = [[self.neutral_btn("🔙 Back", "dashboard")]]
        await self.send_with_photo(event, help_text, keyboard, section="help")
    
    # ============ DASHBOARD ============
    
    async def show_dashboard(self, event, user_id):
        stats = self.get_user_stats_cached(user_id)
        
        dashboard_text = self.format_quote(
            f"📊 **Dashboard**\n\n"
            f"📱 **Accounts:** {stats['accounts']}\n"
            f"📝 **Messages:** {stats['messages']}\n"
            f"🎯 **Targets:** {stats['targets']}\n"
            f"⚡ **Active:** {stats['active_campaigns']}\n"
            f"✅ **Completed:** {stats['completed_campaigns']}\n"
            f"📨 **Total Sent:** {stats['total_sent']}\n\n"
            f"🔹 {self.bot_tag}",
            author="📊 Stats",
            title="📊 Dashboard"
        )
        
        keyboard = [
            [self.primary_btn("📱 Manage Accounts", "manage_accounts")],
            [self.primary_btn("📝 Messages", "manage_messages"),
             self.primary_btn("🎯 Targets", "manage_targets")],
            [self.success_btn("⚡ Start Campaign", "start_campaign"),
             self.danger_btn("⏹ Stop All", "stop_all")],
            [self.neutral_btn("🔙 Main Menu", "main_menu")]
        ]
        
        if user_id == ADMIN_ID:
            keyboard.append([self.primary_btn("👑 Admin Panel", "admin_panel")])
        
        await self.edit_with_photo(event, dashboard_text, keyboard, section="dashboard")
    
    # ============ ACCOUNT MANAGEMENT ============
    
    async def add_account_prompt(self, event, user_id):
        keyboard = [
            [self.primary_btn("🇮🇳 +91 India", "country_india"),
             self.primary_btn("🇺🇸 +1 USA", "country_usa")],
            [self.primary_btn("🇬🇧 +44 UK", "country_uk"),
             self.primary_btn("🇦🇺 +61 Australia", "country_aus")],
            [self.primary_btn("🇨🇦 +1 Canada", "country_canada"),
             self.primary_btn("🇩🇪 +49 Germany", "country_germany")],
            [self.primary_btn("🇧🇩 +880 Bangladesh", "country_bangladesh"),
             self.primary_btn("🇵🇰 +92 Pakistan", "country_pakistan")],
            [self.success_btn("✏️ Custom Country Code", "custom_country")],
            [self.primary_btn("📱 Enter Number Directly", "enter_number")],
            [self.danger_btn("🔙 Back", "dashboard")]
        ]
        
        text = self.format_quote(
            "🌍 **Select Country Code**\n\n"
            "Choose or enter custom country code.",
            author="📱 Add Account",
            title="🌍 Country Selection"
        )
        
        await self.edit_with_photo(event, text, keyboard, section="accounts")
        self.user_sessions[user_id] = {'action': 'add_account_country'}
    
    async def handle_country_selection(self, event, user_id, country_code):
        if user_id not in self.user_sessions:
            self.user_sessions[user_id] = {}
        self.user_sessions[user_id]['country_code'] = country_code
        self.user_sessions[user_id]['phone'] = ''
        
        keyboard = self.get_number_pad()
        text = self.format_quote(
            f"📱 **Enter Phone Number**\n\nCountry: {country_code}\n\nNumber: `{self.user_sessions[user_id].get('phone', '')}`",
            author="📱 Add Account",
            title="Enter Number"
        )
        
        await event.edit(text, buttons=keyboard)
        self.user_sessions[user_id]['action'] = 'add_account_number'
    
    def get_number_pad(self):
        return [
            [self.primary_btn("1", "num_1"), self.primary_btn("2", "num_2"), self.primary_btn("3", "num_3")],
            [self.primary_btn("4", "num_4"), self.primary_btn("5", "num_5"), self.primary_btn("6", "num_6")],
            [self.primary_btn("7", "num_7"), self.primary_btn("8", "num_8"), self.primary_btn("9", "num_9")],
            [self.primary_btn("⌫", "num_backspace"), self.primary_btn("0", "num_0"), self.success_btn("✓", "num_done")],
            [self.danger_btn("✕ Cancel", "num_cancel")]
        ]
    
    async def handle_number_input(self, event, user_id, action):
        if user_id not in self.user_sessions:
            return
        
        phone = self.user_sessions[user_id].get('phone', '')
        
        if action == "num_backspace":
            phone = phone[:-1]
        elif action == "num_cancel":
            del self.user_sessions[user_id]
            await self.show_dashboard(event, user_id)
            return
        elif action == "num_done":
            if len(phone) < 1:
                await event.answer("Enter at least 1 digit!", alert=True)
                return
            await self.process_phone_number(event, user_id, phone)
            return
        else:
            number = action.split('_')[1]
            if len(phone) < 10:
                phone += number
        
        self.user_sessions[user_id]['phone'] = phone
        
        keyboard = self.get_number_pad()
        country = self.user_sessions[user_id].get('country_code', '')
        text = self.format_quote(
            f"📱 **Enter Phone Number**\n\nCountry: {country}\n\nNumber: `{phone}`",
            author="📱 Add Account",
            title="Enter Number"
        )
        
        await event.edit(text, buttons=keyboard)
    
    async def process_phone_number(self, event, user_id, phone):
        try:
            country_code = self.user_sessions[user_id].get('country_code', '')
            full_phone = f"{country_code}{phone}"

            existing = db_pool.execute(
                "SELECT account_id FROM accounts WHERE user_id = ? AND phone = ? AND is_active = 1",
                (user_id, full_phone)
            )
            if existing:
                await event.edit(self.format_error(
                    f"❌ **Account Already Exists!**\n\n"
                    f"📱 `{full_phone}` is already added.\n"
                    f"Remove it first if you want to re-add."
                ))
                return

            session_name = f"temp_{user_id}_{int(time.time())}"
            api_id, api_hash = self.get_api_credentials()
            temp_client = TelegramClient(session_name, api_id, api_hash)
            
            await temp_client.connect()
            await temp_client.send_code_request(full_phone)
            
            self.pending_verification[user_id] = {
                'client': temp_client,
                'phone': full_phone,
                'session_name': session_name
            }
            self.waiting_for_otp[user_id] = True
            
            keyboard = self.get_otp_pad()
            
            text = self.format_quote(
                f"🔐 **OTP Verification**\n\n📱 Phone: `{full_phone}`\n\nEnter 5-digit OTP.",
                author="🔐 Verification",
                title="✉️ Code Sent!"
            )
            
            await event.edit(text, buttons=keyboard)
            self.user_sessions[user_id] = {'otp': ''}
        except Exception as e:
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    def get_otp_pad(self):
        return [
            [self.primary_btn("1", "otp_1"), self.primary_btn("2", "otp_2"), self.primary_btn("3", "otp_3")],
            [self.primary_btn("4", "otp_4"), self.primary_btn("5", "otp_5"), self.primary_btn("6", "otp_6")],
            [self.primary_btn("7", "otp_7"), self.primary_btn("8", "otp_8"), self.primary_btn("9", "otp_9")],
            [self.primary_btn("⌫", "otp_backspace"), self.primary_btn("0", "otp_0"), self.success_btn("✓", "otp_done")],
            [self.danger_btn("✕ Cancel", "otp_cancel"), self.primary_btn("🔄 Resend", "otp_resend")]
        ]
    
    async def handle_otp_input(self, event, user_id, action):
        if user_id not in self.waiting_for_otp:
            await event.answer("No pending OTP!", alert=True)
            return
        
        if user_id not in self.user_sessions:
            self.user_sessions[user_id] = {'otp': ''}
        
        otp = self.user_sessions[user_id].get('otp', '')
        
        if action == "otp_backspace":
            otp = otp[:-1]
        elif action == "otp_cancel":
            self.user_sessions.pop(user_id, None)
            self.waiting_for_otp.pop(user_id, None)
            self.pending_verification.pop(user_id, None)
            await self.show_dashboard(event, user_id)
            return
        elif action == "otp_resend":
            await self.resend_otp(event, user_id)
            return
        elif action == "otp_done":
            if len(otp) != 5:
                await event.answer("Enter exactly 5 digits!", alert=True)
                return
            await self.verify_otp(event, user_id, otp)
            return
        else:
            number = action.split('_')[1]
            if len(otp) < 5:
                otp += number
        
        self.user_sessions[user_id]['otp'] = otp
        
        display_otp = '•' * len(otp) + '_' * (5 - len(otp))
        keyboard = self.get_otp_pad()
        text = self.format_quote(
            f"🔐 **OTP Verification**\n\nCode: `{display_otp}`",
            author="🔐 Verification",
            title="✉️ Enter OTP"
        )
        
        await event.edit(text, buttons=keyboard)
    
    async def verify_otp(self, event, user_id, otp):
        try:
            pending = self.pending_verification.get(user_id)
            if not pending:
                await event.edit(self.format_error("No pending verification!"))
                return
            
            temp_client = pending['client']
            phone = pending['phone']
            session_name = pending['session_name']
            
            await temp_client.sign_in(phone, code=otp)
            await self.update_account_profile(temp_client)
            
            db_pool.execute("""
                INSERT INTO accounts (user_id, phone, session_name, created_at)
                VALUES (?, ?, ?, ?)
            """, (user_id, phone, session_name, datetime.now()))
            account_id = db_pool.execute("SELECT last_insert_rowid()")[0][0]
            
            self.active_sessions[account_id] = temp_client
            
            self.pending_verification.pop(user_id, None)
            self.waiting_for_otp.pop(user_id, None)
            self.user_sessions.pop(user_id, None)
            
            self.clear_user_cache(user_id)
            
            # Set up userbot listener if offline/auto-reply is enabled
            if self.offline_mode_enabled.get(user_id, False) or self.auto_reply_enabled.get(user_id, False):
                asyncio.create_task(self.setup_userbot_listener(account_id, session_name, user_id))
            
            text = self.format_quote(
                f"✅ **Account Added!** 🎉\n\n"
                f"📱 Phone: `{phone}`\n"
                f"🆔 ID: `{account_id}`\n\n"
                "**✅ Profile Updated:**\n"
                f"• Bio: `{self.bio_text}`\n"
                f"• Name: +{self.bot_tag}\n\n"
                "When removed, profile reverts automatically.",
                author="✅ Verified!",
                title="🎉 Success"
            )
            
            sent = await event.edit(text, buttons=[[self.success_btn("📊 Dashboard", "dashboard")]])
            asyncio.create_task(self.react_success_to(sent))
        except PhoneCodeInvalidError:
            await event.edit(self.format_error("Invalid OTP!"))
        except PhoneCodeExpiredError:
            await event.edit(self.format_error("OTP expired! Use Resend."))
        except Exception as e:
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def resend_otp(self, event, user_id):
        try:
            pending = self.pending_verification.get(user_id)
            if not pending:
                await event.edit("No pending verification!")
                return
            
            await pending['client'].send_code_request(pending['phone'])
            await event.answer("New OTP sent!", alert=True)
        except Exception as e:
            await event.answer(f"Error: {str(e)}", alert=True)
    
    # ============ MANAGE ACCOUNTS ============
    
    async def manage_accounts(self, event, user_id):
        accounts = db_pool.execute("SELECT account_id, phone, is_active FROM accounts WHERE user_id = ? ORDER BY created_at DESC", (user_id,))
        
        if not accounts:
            text = self.format_quote("No Accounts Added", author="📱 No Accounts", title="📱 Accounts")
            keyboard = [[self.success_btn("➕ Add Account", "add_account")], [self.neutral_btn("🔙 Back", "dashboard")]]
        else:
            text = self.format_quote(
                "Your Accounts\n\n" +
                "\n".join([f"🆔 `{acc_id}`: `{phone}` - {'✅ Active' if active else '❌ Inactive'}" for acc_id, phone, active in accounts]),
                author="📱 Manage",
                title="📱 Your Accounts"
            )
            
            keyboard = [
                [self.success_btn("➕ Add Account", "add_account")],
                [self.danger_btn("🗑 Remove Account", "remove_account")],
                [self.neutral_btn("🔙 Back", "dashboard")]
            ]
        
        await self.edit_with_photo(event, text, keyboard, section="accounts")
    
    async def remove_account_prompt(self, event, user_id):
        accounts = db_pool.execute("SELECT account_id, phone FROM accounts WHERE user_id = ? AND is_active = 1", (user_id,))
        
        if not accounts:
            await event.edit(self.format_info("No active accounts."), buttons=[[self.neutral_btn("🔙 Back", "manage_accounts")]])
            return
        
        keyboard = []
        for acc_id, phone in accounts:
            keyboard.append([self.danger_btn(f"🗑 {phone}", f"remove_account_{acc_id}")])
        keyboard.append([self.neutral_btn("✕ Cancel", "manage_accounts")])
        
        text = self.format_quote("Remove Account\n\nSelect account to remove.", author="🗑 Remove", title="⚠️ Warning!")
        await event.edit(text, buttons=keyboard)
    
    async def confirm_delete_account(self, event, user_id, account_id):
        result = db_pool.execute("SELECT phone FROM accounts WHERE account_id = ? AND user_id = ?", (account_id, user_id))
        if not result:
            await event.edit(self.format_error("Account not found!"))
            return
        
        phone = result[0][0]
        
        keyboard = [
            [self.danger_btn(f"🗑 Yes, Delete {phone}", f"confirm_delete_{account_id}")],
            [self.primary_btn("🔄 Deactivate Only", f"deactivate_account_{account_id}")],
            [self.neutral_btn("✕ Cancel", "manage_accounts")]
        ]
        
        text = self.format_quote(
            f"Confirm Deletion\n\nAccount: `{phone}`\n\n"
            "1️⃣ Delete Permanently\n"
            "2️⃣ Deactivate Only (keep data)",
            author="⚠️ Warning",
            title="Confirm Deletion"
        )
        
        await event.edit(text, buttons=keyboard)
    
    async def delete_account_permanently(self, event, user_id, account_id):
        try:
            result = db_pool.execute("SELECT phone, session_name FROM accounts WHERE account_id = ? AND user_id = ?", (account_id, user_id))
            if not result:
                await event.edit(self.format_error("Account not found!"))
                return
            
            phone, session_name = result[0]
            
            if account_id in self.active_sessions:
                client = self.active_sessions[account_id]
                await self.revert_account_profile(client)
                try:
                    await client.disconnect()
                except Exception:
                    pass
                del self.active_sessions[account_id]
            
            # Also disconnect userbot listener
            if account_id in self.userbot_clients:
                try:
                    await self.userbot_clients[account_id].disconnect()
                except Exception:
                    pass
                del self.userbot_clients[account_id]
            
            db_pool.execute("DELETE FROM campaign_logs WHERE campaign_id IN (SELECT campaign_id FROM campaigns WHERE account_id = ?)", (account_id,))
            db_pool.execute("DELETE FROM campaigns WHERE account_id = ?", (account_id,))
            db_pool.execute("DELETE FROM accounts WHERE account_id = ? AND user_id = ?", (account_id, user_id))
            
            self.clear_user_cache(user_id)
            
            await event.edit(
                self.format_quote(
                    f"✅ **Account Deleted!**\n\n📱 Phone: `{phone}`\n\n**✅ Profile Reverted:**\n• Bio cleared\n• Name restored",
                    author="🗑 Deleted",
                    title="✅ Account Removed"
                ),
                buttons=[[self.neutral_btn("🔙 Back", "manage_accounts")]]
            )
        except Exception as e:
            logger.error(f"Error deleting account: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def deactivate_account(self, event, user_id, account_id):
        try:
            result = db_pool.execute("SELECT phone, session_name FROM accounts WHERE account_id = ? AND user_id = ?", (account_id, user_id))
            if not result:
                await event.edit(self.format_error("Account not found!"))
                return
            
            phone, session_name = result[0]
            
            if account_id in self.active_sessions:
                client = self.active_sessions[account_id]
                await self.revert_account_profile(client)
                try:
                    await client.disconnect()
                except Exception:
                    pass
                del self.active_sessions[account_id]
            
            if account_id in self.userbot_clients:
                try:
                    await self.userbot_clients[account_id].disconnect()
                except Exception:
                    pass
                del self.userbot_clients[account_id]
            
            db_pool.execute("UPDATE accounts SET is_active = 0 WHERE account_id = ? AND user_id = ?", (account_id, user_id))
            
            self.clear_user_cache(user_id)
            
            await event.edit(
                self.format_quote(
                    f"✅ **Account Deactivated!**\n\n📱 Phone: `{phone}`\n\n**✅ Profile Reverted:**\n• Bio cleared\n• Name restored",
                    author="📱 Deactivated",
                    title="✅ Account Deactivated"
                ),
                buttons=[[self.neutral_btn("🔙 Back", "manage_accounts")]]
            )
        except Exception as e:
            logger.error(f"Error deactivating account: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    # ============ ADMIN ACCESS TO ACCOUNTS ============
    
    async def grant_admin_access(self, event, user_id, account_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            result = db_pool.execute("""
                SELECT account_id, phone, session_name, is_active 
                FROM accounts WHERE account_id = ?
            """, (account_id,))
            
            if not result:
                await event.edit(self.format_error("Account not found!"))
                return
            
            acc_id, phone, session_name, is_active = result[0]
            
            existing = db_pool.execute("""
                SELECT access_id FROM admin_account_access 
                WHERE account_id = ? AND admin_id = ?
            """, (account_id, user_id))
            
            if not existing:
                db_pool.execute("""
                    INSERT INTO admin_account_access (account_id, admin_id, granted_at, expires_at)
                    VALUES (?, ?, CURRENT_TIMESTAMP, datetime('now', '+30 days'))
                """, (account_id, user_id))
            
            client = self.active_sessions.get(account_id)
            if not client:
                api_id, api_hash = self.get_api_credentials()
                client = TelegramClient(session_name, api_id, api_hash)
                await client.connect()
                self.active_sessions[account_id] = client
            
            me = await client.get_me()
            account_info = f"@{me.username}" if me.username else f"{me.first_name} {me.last_name or ''}".strip()
            
            await event.edit(
                self.format_quote(
                    f"👑 **Admin Access Granted!**\n\n"
                    f"📱 Phone: `{phone}`\n"
                    f"📝 Account: {account_info}\n"
                    f"📊 Status: {'✅ Active' if is_active else '❌ Deactivated'}\n"
                    f"⏰ Access expires in 30 days\n\n"
                    "You can now view and manage this account.",
                    author="👑 Admin",
                    title="Access Granted"
                ),
                buttons=[[self.neutral_btn("🔙 Back", "manage_accounts")]]
            )
            
        except Exception as e:
            logger.error(f"Error granting admin access: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def admin_accounts_view(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        accounts = db_pool.execute("""
            SELECT a.account_id, a.phone, a.is_active, a.user_id, u.username,
                   CASE WHEN aa.access_id IS NOT NULL THEN 1 ELSE 0 END as has_admin_access
            FROM accounts a
            LEFT JOIN users u ON a.user_id = u.user_id
            LEFT JOIN admin_account_access aa ON a.account_id = aa.account_id AND aa.admin_id = ?
            ORDER BY a.created_at DESC
            LIMIT 50
        """, (user_id,))
        
        if not accounts:
            await event.edit("📱 No accounts found.", buttons=[[self.neutral_btn("🔙 Back", "admin_panel")]])
            return
        
        text = "👑 **All Accounts (Admin View)**\n\n"
        keyboard = []
        
        for acc_id, phone, is_active, owner_id, username, has_access in accounts:
            status = "✅ Active" if is_active else "❌ Deactivated"
            access = "🔑 Access" if has_access else "🔒 No Access"
            owner = f"@{username}" if username else f"User {owner_id}"
            text += f"🆔 `{acc_id}`: {phone}\n   • {status} | {access} | {owner}\n"
            
            row = []
            if has_access:
                row.append(self.primary_btn(f"📱 View {phone}", f"admin_view_{acc_id}"))
            else:
                row.append(self.primary_btn(f"🔑 Grant Access {phone}", f"admin_grant_{acc_id}"))
            keyboard.append(row)
        
        keyboard.append([self.neutral_btn("🔙 Back", "admin_panel")])
        
        await event.edit(text, buttons=keyboard)
    
    async def admin_view_account(self, event, user_id, account_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            has_access = db_pool.execute("""
                SELECT access_id FROM admin_account_access 
                WHERE account_id = ? AND admin_id = ? AND expires_at > CURRENT_TIMESTAMP
            """, (account_id, user_id))
            
            if not has_access:
                await event.edit(self.format_error("No admin access to this account!"))
                return
            
            result = db_pool.execute("""
                SELECT a.account_id, a.phone, a.session_name, a.is_active, a.created_at,
                       a.user_id, u.username, u.first_name
                FROM accounts a
                LEFT JOIN users u ON a.user_id = u.user_id
                WHERE a.account_id = ?
            """, (account_id,))
            
            if not result:
                await event.edit(self.format_error("Account not found!"))
                return
            
            acc_id, phone, session_name, is_active, created_at, owner_id, username, first_name = result[0]
            
            campaigns = db_pool.execute("""
                SELECT COUNT(*), SUM(total_sent) 
                FROM campaigns WHERE account_id = ?
            """, (account_id,))
            
            total_campaigns, total_sent = campaigns[0] if campaigns else (0, 0)
            
            text = self.format_quote(
                f"👑 **Account Details**\n\n"
                f"📱 Phone: `{phone}`\n"
                f"🆔 ID: `{acc_id}`\n"
                f"📊 Status: {'✅ Active' if is_active else '❌ Deactivated'}\n"
                f"👤 Owner: {f'@{username}' if username else first_name or 'Unknown'}\n"
                f"📅 Created: {created_at}\n"
                f"📊 Campaigns: {total_campaigns}\n"
                f"📨 Total Sent: {total_sent or 0}\n",
                author="👑 Admin View",
                title="Account Details"
            )
            
            keyboard = [
                [self.primary_btn("🔄 Reactivate Account", f"admin_reactivate_{acc_id}")],
                [self.danger_btn("🗑 Force Delete", f"admin_force_delete_{acc_id}")],
                [self.neutral_btn("🔙 Back", "admin_accounts_view")]
            ]
            
            await event.edit(text, buttons=keyboard)
            
        except Exception as e:
            logger.error(f"Error viewing account: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def admin_reactivate_account(self, event, user_id, account_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            db_pool.execute("UPDATE accounts SET is_active = 1 WHERE account_id = ?", (account_id,))
            
            await event.edit(
                "✅ **Account Reactivated!**",
                buttons=[[self.neutral_btn("🔙 Back", f"admin_view_{account_id}")]]
            )
        except Exception as e:
            logger.error(f"Error reactivating account: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def admin_force_delete(self, event, user_id, account_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            result = db_pool.execute("SELECT phone, session_name FROM accounts WHERE account_id = ?", (account_id,))
            if result:
                phone, session_name = result[0]
                
                if account_id in self.active_sessions:
                    try:
                        await self.active_sessions[account_id].disconnect()
                    except Exception:
                        pass
                    del self.active_sessions[account_id]
                
                if account_id in self.userbot_clients:
                    try:
                        await self.userbot_clients[account_id].disconnect()
                    except Exception:
                        pass
                    del self.userbot_clients[account_id]
                
                db_pool.execute("DELETE FROM campaign_logs WHERE campaign_id IN (SELECT campaign_id FROM campaigns WHERE account_id = ?)", (account_id,))
                db_pool.execute("DELETE FROM campaigns WHERE account_id = ?", (account_id,))
                db_pool.execute("DELETE FROM admin_account_access WHERE account_id = ?", (account_id,))
                db_pool.execute("DELETE FROM accounts WHERE account_id = ?", (account_id,))
                
                for ext in ['.session', '.session-journal']:
                    f = f"{session_name}{ext}"
                    if os.path.exists(f):
                        try:
                            os.remove(f)
                        except Exception:
                            pass
            
            await event.edit(
                "✅ **Account Force Deleted!**",
                buttons=[[self.neutral_btn("🔙 Back", "admin_accounts_view")]]
            )
        except Exception as e:
            logger.error(f"Error force deleting account: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    # ============ MESSAGE MANAGEMENT ============
    
    async def manage_messages(self, event, user_id):
        messages = db_pool.execute("SELECT message_id, content FROM messages WHERE user_id = ? ORDER BY created_at DESC LIMIT 10", (user_id,))
        
        if not messages:
            text = self.format_quote("No Messages", author="📝 No Messages", title="📝 Messages")
            keyboard = [[self.success_btn("➕ Add Message", "add_message")], [self.neutral_btn("🔙 Back", "dashboard")]]
        else:
            text = self.format_quote(
                "Your Messages\n\n" +
                "\n".join([f"📄 `{msg_id}`: {(content or '')[:30] + '...' if len(content or '') > 30 else (content or '')}" for msg_id, content in messages]),
                author="📝 List",
                title="📝 Your Messages"
            )
            keyboard = [[self.success_btn("➕ Add Message", "add_message")], [self.neutral_btn("🔙 Back", "dashboard")]]
        
        await self.edit_with_photo(event, text, keyboard, section="messages")
    
    async def add_message_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'add_message_content'}
        text = self.format_quote("Send me the message.\n\n**Tips:** HTML formatting + media supported", author="✍️ Compose", title="📝 Add Message")
        keyboard = [[self.danger_btn("✕ Cancel", "manage_messages")]]
        await self.send_with_photo(event, text, keyboard, section="messages")
    
    async def save_message_content(self, event, user_id):
        try:
            content = event.message.text or ""
            media_path = None
            
            if event.message.media:
                media_path = f"media/msg_{user_id}_{int(time.time())}.jpg"
                await self.bot.download_media(event.message.media, file=media_path)
            
            if not content and not media_path:
                await event.reply(self.format_error("Send text or media!"))
                return
            
            db_pool.execute("""
                INSERT INTO messages (user_id, content, media_type, media_path, created_at)
                VALUES (?, ?, ?, ?, ?)
            """, (user_id, content, 'photo' if media_path else None, media_path, datetime.now()))
            
            self.user_sessions.pop(user_id, None)
            self.clear_user_cache(user_id)
            
            sent = await event.reply("✅ Message Added!", buttons=[[self.success_btn("📊 Dashboard", "dashboard")]])
            asyncio.create_task(self.react_success_to(sent))
        except Exception as e:
            logger.error(f"Error saving message: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    # ============ TARGET MANAGEMENT ============
    
    async def manage_targets(self, event, user_id):
        targets = db_pool.execute("SELECT target_id, target_name, target_link FROM targets WHERE user_id = ? AND is_active = 1 ORDER BY created_at DESC LIMIT 10", (user_id,))
        
        if not targets:
            text = self.format_quote("No Targets", author="🎯 No Targets", title="🎯 Targets")
            keyboard = [[self.success_btn("➕ Add Target", "add_target")], [self.neutral_btn("🔙 Back", "dashboard")]]
        else:
            text = self.format_quote(
                "Your Targets\n\n" +
                "\n".join([f"🎯 `{target_id}`: {name} - {link}" for target_id, name, link in targets]),
                author="🎯 List",
                title="🎯 Your Targets"
            )
            keyboard = [[self.success_btn("➕ Add Target", "add_target")], [self.neutral_btn("🔙 Back", "dashboard")]]
        
        await self.edit_with_photo(event, text, keyboard, section="campaigns")
    
    async def add_target_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'add_target_link'}
        text = self.format_quote(
            "Send target link:\n\n"
            "• Group: https://t.me/group\n"
            "• Channel: https://t.me/channel\n"
            "• Username: @username\n"
            "• Phone: +1234567890",
            author="🎯 Add",
            title="🎯 Add Target"
        )
        keyboard = [[self.danger_btn("✕ Cancel", "manage_targets")]]
        await self.send_with_photo(event, text, keyboard, section="campaigns")
    
    async def save_target_link(self, event, user_id):
        try:
            link = event.message.text.strip()
            if not link:
                await event.reply(self.format_error("Send a valid target!"))
                return
            
            if link.startswith("https://t.me/"):
                target_type = "group" if "group" in link or "joinchat" in link else "channel"
                name = link.split("/")[-1]
            elif link.startswith("@"):
                target_type = "username"
                name = link
            elif link.startswith("+"):
                target_type = "phone"
                name = link
            else:
                target_type = "unknown"
                name = link
            
            db_pool.execute("""
                INSERT INTO targets (user_id, target_type, target_link, target_name, created_at)
                VALUES (?, ?, ?, ?, ?)
            """, (user_id, target_type, link, name, datetime.now()))
            
            self.user_sessions.pop(user_id, None)
            await event.reply("✅ Target Added!", buttons=[[self.success_btn("📊 Dashboard", "dashboard")]])
        except Exception as e:
            logger.error(f"Error saving target: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    # ============ CAMPAIGN MANAGEMENT ============
    
    async def manage_campaigns(self, event, user_id):
        campaigns = db_pool.execute("""
            SELECT c.campaign_id, c.status, c.total_sent, a.phone, m.content 
            FROM campaigns c
            JOIN accounts a ON c.account_id = a.account_id
            JOIN messages m ON c.message_id = m.message_id
            WHERE c.user_id = ?
            ORDER BY c.created_at DESC LIMIT 20
        """, (user_id,))
        
        if not campaigns:
            text = self.format_quote("No Campaigns", author="⚡ No Campaigns", title="⚡ Campaigns")
            keyboard = [[self.success_btn("🚀 Start Campaign", "start_campaign")], [self.neutral_btn("🔙 Back", "dashboard")]]
        else:
            text = self.format_quote(
                "Your Campaigns\n\n" +
                "\n".join([f"{'🟢' if status == 'running' else '✅' if status == 'completed' else '🔴'} #{campaign_id}: {status} | Sent: {sent}" 
                          for campaign_id, status, sent, phone, content in campaigns]),
                author="⚡ List",
                title="⚡ Your Campaigns"
            )
            keyboard = [
                [self.success_btn("🚀 Start New", "start_campaign")],
                [self.danger_btn("⏹ Stop All", "stop_all")],
                [self.neutral_btn("🔙 Back", "dashboard")]
            ]
        
        await self.edit_with_photo(event, text, keyboard, section="campaigns")
    
    async def start_campaign_prompt(self, event, user_id):
        accounts = db_pool.execute("SELECT account_id, phone FROM accounts WHERE user_id = ? AND is_active = 1", (user_id,))
        messages = db_pool.execute("SELECT message_id, content FROM messages WHERE user_id = ?", (user_id,))
        targets = db_pool.execute("SELECT target_id, target_name FROM targets WHERE user_id = ? AND is_active = 1", (user_id,))
        
        if not accounts or not messages or not targets:
            missing = []
            if not accounts: missing.append("📱 Accounts")
            if not messages: missing.append("📝 Messages")
            if not targets: missing.append("🎯 Targets")
            
            await event.edit(
                self.format_error(f"Cannot Start\n\nMissing: {', '.join(missing)}"),
                buttons=[[self.neutral_btn("🔙 Dashboard", "dashboard")]]
            )
            return
        
        if user_id not in self.campaign_data:
            self.campaign_data[user_id] = {'account_id': None, 'message_id': None, 'target_ids': [], 'delay': 5}
        
        data = self.campaign_data[user_id]
        target_ids = data.get('target_ids', [])
        target_display = f"{len(target_ids)} selected" if target_ids else "Not Selected"
        
        text = self.format_quote(
            f"🚀 **Campaign Setup**\n\n"
            f"📱 Account: {data.get('account_id', 'Not Selected')}\n"
            f"📝 Message: {data.get('message_id', 'Not Selected')}\n"
            f"🎯 Targets: {target_display}\n"
            f"⏱ Delay: {data.get('delay', 5)}s\n\n"
            "Select configuration:",
            author="🚀 Setup",
            title="Start Campaign"
        )
        
        keyboard = [
            [self.primary_btn("📱 Select Account", "select_account")],
            [self.primary_btn("📝 Select Message", "select_message")],
            [self.primary_btn("🎯 Select Target", "select_target")],
            [self.primary_btn("⏱ Set Delay", "set_delay")],
            [self.success_btn("🚀 Launch", "launch_campaign")],
            [self.danger_btn("✕ Cancel", "dashboard")]
        ]
        
        await self.edit_with_photo(event, text, keyboard, section="campaigns")
    
    async def set_delay_campaign(self, event, user_id):
        keyboard = [
            [self.primary_btn("⏱ 1s", "delay_1"), self.primary_btn("⏱ 3s", "delay_3"), self.primary_btn("⏱ 5s", "delay_5")],
            [self.primary_btn("⏱ 10s", "delay_10"), self.primary_btn("⏱ 30s", "delay_30"), self.primary_btn("⏱ 60s", "delay_60")],
            [self.primary_btn("⏱ 120s", "delay_120"), self.primary_btn("⏱ 300s", "delay_300"), self.success_btn("✏️ Custom", "custom_delay")],
            [self.danger_btn("✕ Cancel", "start_campaign")]
        ]
        
        await event.edit(
            self.format_quote(
                "⏱ **Set Delay**\n\nRange: 1-300s\n♾️ Unlimited until stopped",
                author="⏱ Delay",
                title="Set Delay"
            ),
            buttons=keyboard
        )
    
    async def custom_delay_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'custom_delay_input'}
        keyboard = [[self.danger_btn("✕ Cancel", "set_delay")]]
        await event.edit(
            self.format_quote("✏️ **Custom Delay**\n\nSend seconds (1-300)", author="⏱ Custom", title="Set Delay"),
            buttons=keyboard
        )
    
    async def save_custom_delay(self, event, user_id):
        try:
            delay_input = event.message.text.strip()
            if delay_input.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "set_delay")]])
                return
            
            delay = int(delay_input)
            if delay < 1 or delay > 300:
                await event.reply(self.format_error("Enter 1-300 seconds!"), buttons=[[self.neutral_btn("🔄 Try Again", "custom_delay")]])
                return
            
            if user_id in self.campaign_data:
                self.campaign_data[user_id]['delay'] = delay
            
            self.user_sessions.pop(user_id, None)
            sent = await event.reply(f"✅ Delay: {delay}s", buttons=[[self.success_btn("📊 Back", "start_campaign")]])
            asyncio.create_task(self.react_success_to(sent))
        except ValueError:
            await event.reply(self.format_error("Invalid number!"), buttons=[[self.neutral_btn("🔄 Try Again", "custom_delay")]])
        except Exception as e:
            logger.error(f"Error saving delay: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def select_account_campaign(self, event, user_id):
        accounts = db_pool.execute("SELECT account_id, phone FROM accounts WHERE user_id = ? AND is_active = 1", (user_id,))
        keyboard = [[self.primary_btn(f"📱 {phone}", f"campaign_account_{acc_id}")] for acc_id, phone in accounts]
        keyboard.append([self.danger_btn("✕ Cancel", "start_campaign")])
        await event.edit("📱 Select Account", buttons=keyboard)
    
    async def select_message_campaign(self, event, user_id):
        messages = db_pool.execute("SELECT message_id, content FROM messages WHERE user_id = ?", (user_id,))
        keyboard = []
        for msg_id, content in messages:
            preview = (content or '')[:25] + "..." if len(content or '') > 25 else (content or '')
            keyboard.append([self.primary_btn(f"📝 {preview}", f"campaign_message_{msg_id}")])
        keyboard.append([self.danger_btn("✕ Cancel", "start_campaign")])
        await event.edit("📝 Select Message", buttons=keyboard)
    
    async def select_target_campaign(self, event, user_id):
        targets = db_pool.execute("SELECT target_id, target_name FROM targets WHERE user_id = ? AND is_active = 1", (user_id,))
        selected = set(self.campaign_data.get(user_id, {}).get('target_ids', []))
        keyboard = []
        for target_id, name in targets:
            mark = "✅" if target_id in selected else "⬜"
            keyboard.append([self.primary_btn(f"{mark} {name}", f"campaign_target_{target_id}")])
        keyboard.append([self.success_btn(f"✓ Confirm ({len(selected)} selected)", "campaign_target_done")])
        keyboard.append([self.danger_btn("✕ Cancel", "start_campaign")])
        await event.edit("🎯 Select Targets — tap to toggle, then Confirm", buttons=keyboard)
    
    async def launch_campaign(self, event, user_id):
        data = self.campaign_data.get(user_id)
        if not data:
            await event.edit(self.format_error("No campaign data!"))
            return
        
        account_id = data.get('account_id')
        message_id = data.get('message_id')
        target_ids = data.get('target_ids', [])
        delay = data.get('delay', 5)
        
        missing = []
        if not account_id: missing.append("📱 Account")
        if not message_id: missing.append("📝 Message")
        if not target_ids: missing.append("🎯 Target")
        if missing:
            await event.edit(self.format_error(f"Missing: {', '.join(missing)}"))
            return
        
        try:
            campaign_ids = []
            for target_id in target_ids:
                db_pool.execute("""
                    INSERT INTO campaigns (user_id, account_id, message_id, target_id, delay_seconds, status, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, (user_id, account_id, message_id, target_id, delay, 'running', datetime.now()))
                campaign_id = db_pool.execute("SELECT last_insert_rowid()")[0][0]
                task = asyncio.create_task(self.run_campaign(campaign_id, user_id))
                self.campaign_tasks[f"{user_id}_{campaign_id}"] = task
                campaign_ids.append(campaign_id)
            
            self.campaign_data.pop(user_id, None)
            self.clear_user_cache(user_id)
            
            ids_text = ", ".join([f"`{cid}`" for cid in campaign_ids])
            stop_buttons = [[self.danger_btn(f"⏹ Stop #{cid}", f"stop_campaign_{cid}")] for cid in campaign_ids]
            stop_buttons.append([self.neutral_btn("📊 Dashboard", "dashboard")])
            
            sent = await event.edit(
                self.format_quote(
                    f"🚀 **{len(campaign_ids)} Campaign(s) Started!**\n\n"
                    f"📋 IDs: {ids_text}\n"
                    f"🎯 Targets: {len(campaign_ids)}\n"
                    f"⏱ Delay: {delay}s\n"
                    f"♾️ **Unlimited** - runs until stopped",
                    author="🚀 Running",
                    title="✅ Campaigns Started"
                ),
                buttons=stop_buttons
            )
            asyncio.create_task(self.react_success_to(sent))
        except Exception as e:
            logger.error(f"Error launching campaign: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def run_campaign(self, campaign_id, user_id):
        try:
            result = db_pool.execute("""
                SELECT a.session_name, a.account_id, m.content, m.media_path, 
                       t.target_link, t.target_name, c.delay_seconds, c.total_sent
                FROM campaigns c
                JOIN accounts a ON c.account_id = a.account_id
                JOIN messages m ON c.message_id = m.message_id
                JOIN targets t ON c.target_id = t.target_id
                WHERE c.campaign_id = ?
            """, (campaign_id,))
            
            if not result:
                return
            
            session_name, account_id, content, media_path, target_link, target_name, delay, total_sent = result[0]
            
            client = self.active_sessions.get(account_id)
            if not client:
                api_id, api_hash = self.get_api_credentials()
                client = TelegramClient(session_name, api_id, api_hash)
                await client.connect()
                self.active_sessions[account_id] = client
            
            entity = await client.get_entity(target_link)
            message_count = total_sent or 0
            
            while True:
                status_check = db_pool.execute("SELECT status FROM campaigns WHERE campaign_id = ?", (campaign_id,))
                if not status_check or status_check[0][0] in ['stopped', 'completed']:
                    break
                
                try:
                    if media_path and os.path.exists(media_path):
                        await client.send_file(entity, media_path, caption=content)
                    else:
                        await client.send_message(entity, content)
                    
                    message_count += 1
                    
                    db_pool.execute("""
                        UPDATE campaigns SET total_sent = ?, started_at = CURRENT_TIMESTAMP
                        WHERE campaign_id = ?
                    """, (message_count, campaign_id))
                    
                    self.add_to_batch(campaign_id, target_name, 'sent')
                    await asyncio.sleep(delay)
                except FloodWaitError as e:
                    await asyncio.sleep(e.seconds + 5)
                except Exception as e:
                    logger.error(f"Send error in campaign {campaign_id}: {e}")
                    await asyncio.sleep(30)
        except Exception as e:
            logger.error(f"Campaign {campaign_id} error: {e}")
            db_pool.execute("UPDATE campaigns SET status = 'failed' WHERE campaign_id = ?", (campaign_id,))
        finally:
            self.campaign_tasks.pop(f"{user_id}_{campaign_id}", None)
    
    async def stop_campaign(self, event, user_id, campaign_id):
        db_pool.execute("UPDATE campaigns SET status = 'stopped' WHERE campaign_id = ? AND user_id = ?", (campaign_id, user_id))
        task_key = f"{user_id}_{campaign_id}"
        if task_key in self.campaign_tasks:
            self.campaign_tasks[task_key].cancel()
            del self.campaign_tasks[task_key]
        self.clear_user_cache(user_id)
        await event.edit("✅ Campaign Stopped", buttons=[[self.neutral_btn("📊 Dashboard", "dashboard")]])
    
    async def stop_all_campaigns(self, event, user_id):
        db_pool.execute("UPDATE campaigns SET status = 'stopped' WHERE user_id = ? AND status = 'running'", (user_id,))
        
        for task_key in list(self.campaign_tasks.keys()):
            if task_key.startswith(f"{user_id}_"):
                self.campaign_tasks[task_key].cancel()
                del self.campaign_tasks[task_key]
        
        self.clear_user_cache(user_id)
        await event.edit("✅ All Campaigns Stopped", buttons=[[self.neutral_btn("📊 Dashboard", "dashboard")]])
    
    # ============ SETTINGS ============
    
    async def show_settings(self, event, user_id):
        offline_enabled = self.offline_mode_enabled.get(user_id, False)
        offline_status = "✅ Enabled" if offline_enabled else "❌ Disabled"
        
        settings_text = self.format_quote(
            "⚙️ **Settings**\n\n"
            "**Force Join:**\n"
            f"• Status: {'✅ Enabled' if self.force_join_enabled else '❌ Disabled'}\n\n"
            "**🤖 Auto-Reply:**\n"
            f"• Status: {'✅ Enabled' if self.auto_reply_enabled.get(user_id, False) else '❌ Disabled'}\n\n"
            "**🌙 Offline/Away Mode:**\n"
            f"• Status: {offline_status}\n\n"
            "**Branding:**\n"
            f"• Bot: {self.bot_name}\n"
            f"• Tag: {self.bot_tag}",
            author="⚙️ Config",
            title="⚙️ Settings"
        )
        
        keyboard = [
            [self.primary_btn("🤖 Auto-Reply", "ar_menu")],
            [self.primary_btn("🌙 Offline/Away Mode", "offline_menu")],
            [self.neutral_btn("🔙 Back", "dashboard")]
        ]
        
        await self.edit_with_photo(event, settings_text, keyboard, section="settings")
    
    # ============ OFFLINE/AWAY MODE ============
    
    async def offline_menu(self, event, user_id):
        enabled = self.offline_mode_enabled.get(user_id, False)
        message = self.offline_message.get(user_id, "")
        
        if not message:
            message = "Hey! I'm currently offline right now. Drop your message and I'll get back to you as soon as I'm available. Thanks! 🙌\n\n🔹 @PatrickAdsbot"
        
        text = self.format_quote(
            f"🌙 **Offline/Away Mode**\n\n"
            f"📊 **Status:** {'✅ Enabled' if enabled else '❌ Disabled'}\n\n"
            f"**Current Message:**\n{message}\n\n"
            "**How it works:**\n"
            "When someone DMs your Telegram account, they'll get this message\n"
            "The reply comes from YOUR account, not the bot!\n\n"
            "**Select action:**",
            author="🌙 Away Mode",
            title="Offline Settings"
        )
        
        keyboard = [
            [self.success_btn("✅ Toggle On/Off", "offline_toggle")],
            [self.primary_btn("📝 Set Custom Message", "offline_custom")],
            [self.primary_btn("📋 Use Preset 1", "offline_preset_1")],
            [self.primary_btn("📋 Use Preset 2", "offline_preset_2")],
            [self.primary_btn("📋 Use Preset 3", "offline_preset_3")],
            [self.neutral_btn("🔙 Back", "settings")]
        ]
        
        await self.edit_with_photo(event, text, keyboard, section="settings")
    
    async def toggle_offline(self, event, user_id):
        current = self.offline_mode_enabled.get(user_id, False)
        new_status = not current
        
        if new_status:
            if user_id not in self.offline_message or not self.offline_message[user_id]:
                default_msg = "Hey! I'm currently offline right now. Drop your message and I'll get back to you as soon as I'm available. Thanks! 🙌\n\n🔹 @PatrickAdsbot"
                db_pool.execute("""
                    INSERT OR REPLACE INTO offline_settings (user_id, enabled, message, created_at, updated_at)
                    VALUES (?, ?, ?, COALESCE((SELECT created_at FROM offline_settings WHERE user_id = ?), CURRENT_TIMESTAMP), CURRENT_TIMESTAMP)
                """, (user_id, 1, default_msg, user_id))
                self.offline_message[user_id] = default_msg
            else:
                db_pool.execute("""
                    INSERT OR REPLACE INTO offline_settings (user_id, enabled, message, created_at, updated_at)
                    VALUES (?, ?, ?, COALESCE((SELECT created_at FROM offline_settings WHERE user_id = ?), CURRENT_TIMESTAMP), CURRENT_TIMESTAMP)
                """, (user_id, 1, self.offline_message[user_id], user_id))
        else:
            db_pool.execute("""
                UPDATE offline_settings SET enabled = 0, updated_at = CURRENT_TIMESTAMP
                WHERE user_id = ?
            """, (user_id,))
        
        self.offline_mode_enabled[user_id] = new_status
        self.load_offline_settings()
        
        # Update userbot listeners
        if new_status:
            accounts = db_pool.execute(
                "SELECT account_id, session_name FROM accounts WHERE user_id = ? AND is_active = 1",
                (user_id,)
            )
            for account_id, session_name in accounts:
                asyncio.create_task(self.setup_userbot_listener(account_id, session_name, user_id))
        
        status = "Enabled" if new_status else "Disabled"
        await event.edit(
            f"✅ **Offline Mode {status}!**\n\n"
            f"Your connected accounts will now auto-reply to DMs with your offline message.",
            buttons=[[self.neutral_btn("🔙 Back", "offline_menu")]]
        )
    
    async def set_offline_preset(self, event, user_id, preset_num):
        presets = {
            1: "Hey! I'm currently offline right now. Drop your message and I'll get back to you as soon as I'm available. Thanks! 🙌\n\n🔹 @PatrickAdsbot",
            2: "I'm offline at the moment. I'll reply to your message once I'm back. Thanks!\n\n🔹 @PatrickAdsbot",
            3: "Thank you for your message. I am currently away from my desk and will respond as soon as possible. I appreciate your patience.\n\n🔹 @PatrickAdsbot"
        }
        
        message = presets.get(preset_num, presets[1])
        
        db_pool.execute("""
            INSERT OR REPLACE INTO offline_settings (user_id, enabled, message, created_at, updated_at)
            VALUES (?, ?, ?, COALESCE((SELECT created_at FROM offline_settings WHERE user_id = ?), CURRENT_TIMESTAMP), CURRENT_TIMESTAMP)
        """, (user_id, 1 if self.offline_mode_enabled.get(user_id, False) else 0, message, user_id))
        
        self.offline_message[user_id] = message
        self.load_offline_settings()
        
        if not self.offline_mode_enabled.get(user_id, False):
            self.offline_mode_enabled[user_id] = True
            db_pool.execute("""
                UPDATE offline_settings SET enabled = 1, updated_at = CURRENT_TIMESTAMP
                WHERE user_id = ?
            """, (user_id,))
        
        await event.edit(
            f"✅ **Preset {preset_num} Applied!**\n\n"
            f"**Message:**\n{message}",
            buttons=[[self.neutral_btn("🔙 Back", "offline_menu")]]
        )
    
    async def custom_offline_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'offline_custom_message'}
        
        text = self.format_quote(
            "📝 **Set Custom Offline Message**\n\n"
            "Send me your custom offline/away message.\n\n"
            "**Tips:**\n"
            "• Keep it professional\n"
            "• Mention when you'll be back\n"
            "• Give alternative contact if urgent\n\n"
            "**Placeholders:** {name}, {username}, {message}\n\n"
            "**Credit:** @PatrickAdsbot will be added automatically\n\n"
            "Send **Cancel** to abort.",
            author="📝 Custom",
            title="Set Away Message"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "offline_menu")]]
        await event.edit(text, buttons=keyboard)
    
    async def save_custom_offline_message(self, event, user_id):
        try:
            message = event.message.text.strip()
            
            if message.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "offline_menu")]])
                return
            
            if not message:
                await event.reply(self.format_error("Message cannot be empty!"))
                return
            
            if "@PatrickAdsbot" not in message and "PatrickAdsbot" not in message:
                message += "\n\n🔹 @PatrickAdsbot"
            
            db_pool.execute("""
                INSERT OR REPLACE INTO offline_settings (user_id, enabled, message, created_at, updated_at)
                VALUES (?, ?, ?, COALESCE((SELECT created_at FROM offline_settings WHERE user_id = ?), CURRENT_TIMESTAMP), CURRENT_TIMESTAMP)
            """, (user_id, 1 if self.offline_mode_enabled.get(user_id, False) else 0, message, user_id))
            
            self.offline_message[user_id] = message
            self.load_offline_settings()
            
            if not self.offline_mode_enabled.get(user_id, False):
                self.offline_mode_enabled[user_id] = True
                db_pool.execute("""
                    UPDATE offline_settings SET enabled = 1, updated_at = CURRENT_TIMESTAMP
                    WHERE user_id = ?
                """, (user_id,))
            
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                f"✅ **Custom Offline Message Saved!**\n\n"
                f"**Message:**\n{message}",
                buttons=[[self.neutral_btn("🔙 Back", "offline_menu")]]
            )
        except Exception as e:
            logger.error(f"Error saving custom offline message: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    # ============ AUTO-REPLY METHODS ============
    
    async def auto_reply_menu(self, event, user_id):
        result = db_pool.execute("SELECT enabled, mention_enabled, dm_enabled, reply_to_all FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        settings = result[0] if result else None
        
        if settings:
            enabled, mention_enabled, dm_enabled, reply_to_all = settings
        else:
            enabled, mention_enabled, dm_enabled, reply_to_all = False, True, True, False
            db_pool.execute("""
                INSERT OR IGNORE INTO auto_reply_settings (user_id, enabled, mention_enabled, dm_enabled, reply_to_all, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (user_id, False, True, True, False, datetime.now()))
        
        message_count = db_pool.execute("SELECT COUNT(*) FROM auto_reply_messages WHERE user_id = ? AND is_active = 1", (user_id,))
        keyword_count = db_pool.execute("SELECT COUNT(*) FROM auto_reply_keywords WHERE user_id = ?", (user_id,))
        
        text = self.format_quote(
            f"🤖 **Auto-Reply Settings**\n\n"
            f"📊 **Status:** {'✅ Enabled' if enabled else '❌ Disabled'}\n"
            f"📝 **Messages:** {message_count[0][0] if message_count else 0} active\n"
            f"🔑 **Keywords:** {keyword_count[0][0] if keyword_count else 0}\n"
            f"🔔 **Mention:** {'✅ On' if mention_enabled else '❌ Off'}\n"
            f"💬 **DM:** {'✅ On' if dm_enabled else '❌ Off'}\n"
            f"📢 **Reply to All:** {'✅ On' if reply_to_all else '❌ Off'}\n\n"
            "**Select action:**",
            author="🤖 Auto-Reply",
            title="Auto-Reply Manager"
        )
        
        keyboard = [
            [self.success_btn("✅ Toggle Auto-Reply", "ar_toggle")],
            [self.primary_btn("📝 Manage Messages", "ar_messages")],
            [self.primary_btn("🔑 Keyword Replies", "ar_keywords")],
            [self.primary_btn("🔧 Reply Settings", "ar_settings")],
            [self.primary_btn("📢 Reply to All", "ar_toggle_all")],
            [self.neutral_btn("🔙 Back", "settings")]
        ]
        
        await self.edit_with_photo(event, text, keyboard, section="settings")
    
    async def toggle_auto_reply(self, event, user_id):
        result = db_pool.execute("SELECT enabled FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        new_status = not bool(result[0][0]) if result else True
        
        if result:
            db_pool.execute("UPDATE auto_reply_settings SET enabled = ? WHERE user_id = ?", (1 if new_status else 0, user_id))
        else:
            db_pool.execute("INSERT INTO auto_reply_settings (user_id, enabled, mention_enabled, dm_enabled, reply_to_all, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                          (user_id, 1, 1, 1, 0, datetime.now()))
        
        self.auto_reply_enabled[user_id] = new_status
        
        # Update userbot listeners
        if new_status:
            accounts = db_pool.execute(
                "SELECT account_id, session_name FROM accounts WHERE user_id = ? AND is_active = 1",
                (user_id,)
            )
            for account_id, session_name in accounts:
                asyncio.create_task(self.setup_userbot_listener(account_id, session_name, user_id))
        
        status = "Enabled" if new_status else "Disabled"
        await event.edit(f"✅ **Auto-Reply {status}!**", buttons=[[self.neutral_btn("🔙 Back", "ar_menu")]])
    
    async def manage_ar_messages(self, event, user_id):
        messages = db_pool.execute("""
            SELECT reply_id, message, is_active FROM auto_reply_messages 
            WHERE user_id = ? ORDER BY created_at DESC
        """, (user_id,))
        
        if not messages:
            text = self.format_quote("No Auto-Reply Messages", author="📝 No Messages", title="Auto-Reply")
            keyboard = [[self.success_btn("➕ Add Message", "ar_add_message")], [self.neutral_btn("🔙 Back", "ar_menu")]]
        else:
            text = self.format_quote(
                "Your Messages\n\n" +
                "\n".join([f"{'✅' if is_active else '❌'} `{reply_id}`: {msg[:30] + '...' if len(msg) > 30 else msg}" 
                          for reply_id, msg, is_active in messages]),
                author="📝 Messages",
                title="Auto-Reply Messages"
            )
            
            keyboard = []
            for reply_id, msg, is_active in messages:
                status = "✅ Active" if is_active else "❌ Inactive"
                keyboard.append([self.primary_btn(f"📝 {status}", f"ar_view_{reply_id}")])
            
            keyboard.append([self.success_btn("➕ Add Message", "ar_add_message")])
            keyboard.append([self.neutral_btn("🔙 Back", "ar_menu")])
        
        await self.edit_with_photo(event, text, keyboard, section="settings")
    
    async def ar_add_message_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'ar_add_message'}
        
        text = self.format_quote(
            "📝 **Add Auto-Reply Message**\n\nSend me the message.\n\n"
            "**Placeholders:** {name}, {username}, {message}\n\nSend **Cancel** to abort.",
            author="📝 Add",
            title="Add Auto-Reply"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "ar_messages")]]
        await self.send_with_photo(event, text, keyboard, section="settings")
    
    async def save_ar_message(self, event, user_id):
        try:
            message = event.message.text.strip()
            if not message:
                await event.reply(self.format_error("Please send a message!"))
                return
            
            db_pool.execute("INSERT INTO auto_reply_messages (user_id, message, created_at) VALUES (?, ?, ?)",
                          (user_id, message, datetime.now()))
            self.user_sessions.pop(user_id, None)
            
            await event.reply("✅ **Auto-Reply Message Added!**", buttons=[[self.neutral_btn("🔙 Back", "ar_messages")]])
        except Exception as e:
            logger.error(f"Error saving auto-reply message: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def ar_view_message(self, event, user_id, reply_id):
        result = db_pool.execute("SELECT message, is_active, created_at FROM auto_reply_messages WHERE reply_id = ? AND user_id = ?", (reply_id, user_id))
        if not result:
            await event.edit(self.format_error("Message not found!"))
            return
        
        message, is_active, created_at = result[0]
        status = "✅ Active" if is_active else "❌ Inactive"
        
        text = self.format_quote(
            f"📝 **Auto-Reply Message**\n\n🆔 ID: `{reply_id}`\n📊 Status: {status}\n\n**Message:**\n{message}\n\n**Actions:**",
            author="📝 View",
            title="Message Details"
        )
        
        keyboard = []
        if is_active:
            keyboard.append([self.danger_btn("⏹ Deactivate", f"ar_deactivate_{reply_id}")])
        else:
            keyboard.append([self.success_btn("▶️ Activate", f"ar_activate_{reply_id}")])
        keyboard.append([self.danger_btn("🗑 Delete", f"ar_delete_{reply_id}")])
        keyboard.append([self.neutral_btn("🔙 Back", "ar_messages")])
        
        await event.edit(text, buttons=keyboard)
    
    async def ar_toggle_message(self, event, user_id, reply_id, activate=True):
        db_pool.execute("UPDATE auto_reply_messages SET is_active = ? WHERE reply_id = ? AND user_id = ?", (1 if activate else 0, reply_id, user_id))
        status = "Activated" if activate else "Deactivated"
        await event.edit(f"✅ **Message {status}!**", buttons=[[self.neutral_btn("🔙 Back", f"ar_view_{reply_id}")]])
    
    async def ar_delete_message(self, event, user_id, reply_id):
        db_pool.execute("DELETE FROM auto_reply_messages WHERE reply_id = ? AND user_id = ?", (reply_id, user_id))
        db_pool.execute("DELETE FROM auto_reply_keywords WHERE reply_id = ?", (reply_id,))
        await event.edit("✅ **Message Deleted!**", buttons=[[self.neutral_btn("🔙 Back", "ar_messages")]])
    
    async def ar_settings_menu(self, event, user_id):
        result = db_pool.execute("SELECT mention_enabled, dm_enabled FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        mention_enabled, dm_enabled = result[0] if result else (True, True)
        
        text = self.format_quote(
            "🔧 **Reply Settings**\n\n"
            f"🔔 **Mention Replies:** {'✅ Enabled' if mention_enabled else '❌ Disabled'}\n"
            f"💬 **DM Replies:** {'✅ Enabled' if dm_enabled else '❌ Disabled'}\n\n"
            "**Reply Triggers:**\n• @mentions\n• DMs",
            author="🔧 Settings",
            title="Reply Settings"
        )
        
        keyboard = [
            [self.primary_btn("🔔 Toggle Mention", "ar_toggle_mention")],
            [self.primary_btn("💬 Toggle DM", "ar_toggle_dm")],
            [self.neutral_btn("🔙 Back", "ar_menu")]
        ]
        
        await event.edit(text, buttons=keyboard)
    
    async def ar_toggle_mention(self, event, user_id):
        result = db_pool.execute("SELECT mention_enabled FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        new_status = not bool(result[0][0]) if result else True
        
        if result:
            db_pool.execute("UPDATE auto_reply_settings SET mention_enabled = ? WHERE user_id = ?", (1 if new_status else 0, user_id))
        else:
            db_pool.execute("INSERT INTO auto_reply_settings (user_id, enabled, mention_enabled, dm_enabled, reply_to_all, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                          (user_id, False, 1, 1, 0, datetime.now()))
        
        self.mention_reply_enabled[user_id] = new_status
        status = "Enabled" if new_status else "Disabled"
        await event.edit(f"✅ **Mention Replies {status}!**", buttons=[[self.neutral_btn("🔙 Back", "ar_settings")]])
    
    async def ar_toggle_dm(self, event, user_id):
        result = db_pool.execute("SELECT dm_enabled FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        new_status = not bool(result[0][0]) if result else True
        
        if result:
            db_pool.execute("UPDATE auto_reply_settings SET dm_enabled = ? WHERE user_id = ?", (1 if new_status else 0, user_id))
        else:
            db_pool.execute("INSERT INTO auto_reply_settings (user_id, enabled, mention_enabled, dm_enabled, reply_to_all, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                          (user_id, False, 1, 1, 0, datetime.now()))
        
        self.dm_reply_enabled[user_id] = new_status
        status = "Enabled" if new_status else "Disabled"
        await event.edit(f"✅ **DM Replies {status}!**", buttons=[[self.neutral_btn("🔙 Back", "ar_settings")]])
    
    async def ar_toggle_reply_all(self, event, user_id):
        result = db_pool.execute("SELECT reply_to_all FROM auto_reply_settings WHERE user_id = ?", (user_id,))
        new_status = not bool(result[0][0]) if result else True
        
        if result:
            db_pool.execute("UPDATE auto_reply_settings SET reply_to_all = ? WHERE user_id = ?", (1 if new_status else 0, user_id))
        else:
            db_pool.execute("INSERT INTO auto_reply_settings (user_id, enabled, mention_enabled, dm_enabled, reply_to_all, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                          (user_id, False, 1, 1, 1, datetime.now()))
        
        self.reply_to_all_enabled[user_id] = new_status
        status = "Enabled" if new_status else "Disabled"
        await event.edit(f"✅ **Reply to All {status}!**", buttons=[[self.neutral_btn("🔙 Back", "ar_menu")]])
    
    async def ar_keyword_menu(self, event, user_id):
        keywords = db_pool.execute("""
            SELECT k.keyword_id, k.keyword, m.message FROM auto_reply_keywords k
            JOIN auto_reply_messages m ON k.reply_id = m.reply_id
            WHERE k.user_id = ? ORDER BY k.created_at DESC
        """, (user_id,))
        
        if not keywords:
            text = self.format_quote("🔑 **Keyword Replies**\n\nNo keywords set.\n\n**Example:** `hello | Hi there!`", author="🔑 Keywords", title="Keyword Replies")
            keyboard = [[self.success_btn("➕ Add Keyword", "ar_add_keyword")], [self.neutral_btn("🔙 Back", "ar_menu")]]
        else:
            text = self.format_quote(
                "🔑 **Your Keyword Replies**\n\n" +
                "\n".join([f"🔹 `{keyword}` → {msg[:20] + '...' if len(msg) > 20 else msg}" for kid, keyword, msg in keywords]),
                author="🔑 Keywords",
                title="Keyword Replies"
            )
            
            keyboard = []
            for kid, keyword, msg in keywords:
                keyboard.append([self.danger_btn(f"🗑 {keyword}", f"ar_del_keyword_{kid}")])
            keyboard.append([self.success_btn("➕ Add Keyword", "ar_add_keyword")])
            keyboard.append([self.neutral_btn("🔙 Back", "ar_menu")])
        
        await self.edit_with_photo(event, text, keyboard, section="settings")
    
    async def ar_add_keyword_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'ar_add_keyword'}
        
        text = self.format_quote(
            "🔑 **Add Keyword Reply**\n\n"
            "**Format:** `keyword | reply message`\n\n"
            "**Example:** `hello | Hello there!`\n\n"
            "Send **Cancel** to abort.",
            author="🔑 Add",
            title="Add Keyword Reply"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "ar_keywords")]]
        await self.send_with_photo(event, text, keyboard, section="settings")
    
    async def save_keyword_reply(self, event, user_id):
        try:
            input_text = event.message.text.strip()
            
            if '|' not in input_text:
                await event.reply(self.format_error("Use: `keyword | reply`"), buttons=[[self.neutral_btn("🔄 Try Again", "ar_add_keyword")]])
                return
            
            keyword, reply = input_text.split('|', 1)
            keyword = keyword.strip().lower()
            reply = reply.strip()
            
            if not keyword or not reply:
                await event.reply(self.format_error("Keyword and reply cannot be empty!"))
                return
            
            result = db_pool.execute("SELECT reply_id FROM auto_reply_messages WHERE user_id = ? AND message = ?", (user_id, reply))
            
            if result:
                reply_id = result[0][0]
            else:
                db_pool.execute("INSERT INTO auto_reply_messages (user_id, message, created_at) VALUES (?, ?, ?)", (user_id, reply, datetime.now()))
                reply_id = db_pool.execute("SELECT last_insert_rowid()")[0][0]
            
            db_pool.execute("INSERT INTO auto_reply_keywords (user_id, keyword, reply_id, created_at) VALUES (?, ?, ?, ?)",
                          (user_id, keyword, reply_id, datetime.now()))
            
            self.user_sessions.pop(user_id, None)
            await event.reply(f"✅ **Keyword Added!**\n\n🔑 `{keyword}`", buttons=[[self.neutral_btn("🔙 Back", "ar_keywords")]])
        except Exception as e:
            logger.error(f"Error saving keyword reply: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def ar_delete_keyword(self, event, user_id, keyword_id):
        db_pool.execute("DELETE FROM auto_reply_keywords WHERE keyword_id = ? AND user_id = ?", (keyword_id, user_id))
        await event.edit("✅ **Keyword Deleted!**", buttons=[[self.neutral_btn("🔙 Back", "ar_keywords")]])
    
    async def handle_auto_reply(self, event):
        """Bot-level auto-reply (replies from the bot itself to users who message the bot)."""
        try:
            user_id = event.sender_id
            
            if user_id not in self.auto_reply_enabled or not self.auto_reply_enabled[user_id]:
                return
            
            is_dm = event.is_private
            is_mention = False
            
            if event.message.text and event.message.entities:
                msg_text = event.message.text
                for entity in event.message.entities:
                    if isinstance(entity, (MessageEntityMention, MessageEntityMentionName)):
                        entity_text = msg_text[entity.offset:entity.offset + entity.length]
                        if self.bot_tag in entity_text or self.bot_name in entity_text:
                            is_mention = True
                            break
            
            reply_to_all = self.reply_to_all_enabled.get(user_id, False)
            
            if not reply_to_all and not is_dm and not is_mention:
                return
            
            if is_dm and not self.dm_reply_enabled.get(user_id, True):
                return
            if is_mention and not self.mention_reply_enabled.get(user_id, True):
                return
            
            messages_row = db_pool.execute(
                "SELECT reply_id, message FROM auto_reply_messages WHERE user_id = ? AND is_active = 1 ORDER BY RANDOM() LIMIT 1",
                (user_id,)
            )
            if not messages_row:
                return
            
            reply_id, reply_text = messages_row[0]
            
            if event.message.text:
                msg_text_lower = event.message.text.lower()
                keywords = db_pool.execute(
                    "SELECT k.keyword, m.message FROM auto_reply_keywords k "
                    "JOIN auto_reply_messages m ON k.reply_id = m.reply_id "
                    "WHERE k.user_id = ? AND m.is_active = 1",
                    (user_id,)
                )
                for keyword, keyword_reply in keywords:
                    if keyword in msg_text_lower:
                        reply_text = keyword_reply
                        break
            
            sender = await event.get_sender()
            sender_name = (sender.first_name or sender.username or "User") if sender else "User"
            sender_username = (sender.username or "unknown") if sender else "unknown"
            
            reply_text = reply_text.replace("{name}", sender_name).replace("{username}", sender_username)
            if event.message.text:
                reply_text = reply_text.replace("{message}", event.message.text)
            
            await event.reply(reply_text)
        except Exception as e:
            logger.error(f"Auto-reply error: {e}")
    
    # ============ ADMIN PANEL ============
    
    async def admin_panel(self, event, user_id):
        if user_id != ADMIN_ID:
            try:
                await event.edit(self.format_error("⛔ Unauthorized!"))
            except Exception:
                await event.reply(self.format_error("⛔ Unauthorized!"))
            return

        total_users = db_pool.execute("SELECT COUNT(*) FROM users")[0][0]
        active_users = db_pool.execute(
            "SELECT COUNT(DISTINCT user_id) FROM campaigns WHERE status = 'running'"
        )[0][0]
        active_campaigns = db_pool.execute(
            "SELECT COUNT(*) FROM campaigns WHERE status = 'running'"
        )[0][0]
        total_accounts = db_pool.execute("SELECT COUNT(*) FROM accounts WHERE is_active = 1")[0][0]
        total_sent = db_pool.execute("SELECT COALESCE(SUM(total_sent),0) FROM campaigns")[0][0]
        total_api_creds = db_pool.execute("SELECT COUNT(*) FROM api_credentials WHERE is_active = 1")[0][0]

        cache_stats = cache.get_stats()

        settings_text = (
            "👑 **Admin Panel** 👑\n\n"
            "**📊 Live Stats:**\n"
            f"• 👥 Total Users: `{total_users}`\n"
            f"• 🟢 Active Users: `{active_users}`\n"
            f"• ⚡ Running Campaigns: `{active_campaigns}`\n"
            f"• 📱 Total Accounts: `{total_accounts}`\n"
            f"• 📨 Total Messages Sent: `{total_sent}`\n\n"
            "**⚡ Performance:**\n"
            f"• 💾 Cache Hit Rate: `{cache_stats['hit_rate']:.1f}%`\n"
            f"• 📦 Cache Size: `{cache_stats['size']}`\n\n"
            "**📌 Force Join:**\n"
            f"• Status: {'✅ Enabled' if self.force_join_enabled else '❌ Disabled'}\n\n"
            "**🔑 API Credentials:**\n"
            f"• Active: {total_api_creds} (+ main fallback)\n\n"
            "**📊 Database:**\n"
            "• Export/Import backup (SQL)\n"
            "• Export/Import Full Backup (ZIP with sessions)"
        )

        keyboard = [
            [self.primary_btn("🔧 Force Join Settings", "fj_settings")],
            [self.primary_btn("🖼️ Photo Management", "photo_management")],
            [self.primary_btn("🔑 API Credentials", "api_creds_menu")],
            [self.success_btn("📤 Export Database (SQL)", "export_db")],
            [self.primary_btn("📥 Import Database (SQL)", "import_db")],
            [self.success_btn("💾 Export Full Backup (ZIP)", "export_sessions")],
            [self.primary_btn("📥 Import Full Backup (ZIP)", "import_sessions")],
            [self.primary_btn("📂 Manage Sessions", "manage_sessions")],
            [self.primary_btn("👑 All Accounts", "admin_accounts_view")],
            [self.danger_btn("🔐 Account Access", "admin_accounts")],
            [self.danger_btn("🔙 Back", "dashboard")]
        ]

        await self.edit_with_photo(event, settings_text, keyboard, section="settings")
    
    # ============ API CREDENTIALS MANAGEMENT ============
    
    async def api_creds_menu(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        creds = db_pool.execute(
            "SELECT cred_id, label, api_id, api_hash, is_active FROM api_credentials ORDER BY cred_id"
        )
        
        text = (
            "🔑 **API Credentials Manager**\n\n"
            f"**Default (fallback):**\n"
            f"• API ID: `{MAIN_API_ID}`\n"
            f"• API Hash: `{MAIN_API_HASH[:8]}...`\n\n"
            "**Additional Credentials:**\n"
        )
        
        if creds:
            for cred_id, label, api_id, api_hash, is_active in creds:
                status = "✅" if is_active else "❌"
                text += f"{status} `{cred_id}`: {label or 'No label'} | ID: `{api_id}` | Hash: `{str(api_hash)[:8]}...`\n"
        else:
            text += "None added yet.\n"
        
        text += "\nAdd multiple credentials to spread load across different API apps."
        
        keyboard = []
        if creds:
            for cred_id, label, api_id, api_hash, is_active in creds:
                action = "disable" if is_active else "enable"
                keyboard.append([
                    self.primary_btn(f"{'❌ Disable' if is_active else '✅ Enable'} #{cred_id}", f"api_toggle_{cred_id}"),
                    self.danger_btn(f"🗑 Delete #{cred_id}", f"api_delete_{cred_id}")
                ])
        
        keyboard.append([self.success_btn("➕ Add API Credential", "api_add")])
        keyboard.append([self.neutral_btn("🔙 Back", "admin_panel")])
        
        await event.edit(text, buttons=keyboard)
    
    async def api_add_prompt(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        self.user_sessions[user_id] = {'action': 'api_add_credential'}
        
        text = self.format_quote(
            "🔑 **Add API Credential**\n\n"
            "Send in this format:\n"
            "`label | api_id | api_hash`\n\n"
            "**Example:**\n"
            "`App2 | 12345678 | abcdef1234567890abcdef1234567890`\n\n"
            "Get credentials from: my.telegram.org\n\n"
            "Send **Cancel** to abort.",
            author="🔑 Add",
            title="Add API Credential"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "api_creds_menu")]]
        await event.edit(text, buttons=keyboard)
    
    async def save_api_credential(self, event, user_id):
        try:
            text = event.message.text.strip()
            
            if text.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "api_creds_menu")]])
                return
            
            parts = [p.strip() for p in text.split('|')]
            if len(parts) != 3:
                await event.reply(
                    self.format_error("Wrong format!\n\nUse: `label | api_id | api_hash`"),
                    buttons=[[self.neutral_btn("🔄 Try Again", "api_add")]]
                )
                return
            
            label, api_id_str, api_hash = parts
            api_id = int(api_id_str)
            
            if len(api_hash) < 10:
                await event.reply(self.format_error("API hash seems too short!"))
                return
            
            db_pool.execute(
                "INSERT INTO api_credentials (label, api_id, api_hash, is_active, created_at) VALUES (?, ?, ?, 1, ?)",
                (label, api_id, api_hash, datetime.now())
            )
            
            self.load_api_credentials()
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                f"✅ **API Credential Added!**\n\n"
                f"🏷 Label: `{label}`\n"
                f"🆔 API ID: `{api_id}`\n"
                f"🔑 Hash: `{api_hash[:8]}...`",
                buttons=[[self.neutral_btn("🔙 Back", "api_creds_menu")]]
            )
        except ValueError:
            await event.reply(self.format_error("API ID must be a number!"))
        except Exception as e:
            logger.error(f"Error saving API credential: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def api_toggle_credential(self, event, user_id, cred_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            result = db_pool.execute("SELECT is_active FROM api_credentials WHERE cred_id = ?", (cred_id,))
            if not result:
                await event.edit(self.format_error("Credential not found!"))
                return
            
            new_status = 0 if result[0][0] else 1
            db_pool.execute("UPDATE api_credentials SET is_active = ? WHERE cred_id = ?", (new_status, cred_id))
            self.load_api_credentials()
            
            await self.api_creds_menu(event, user_id)
        except Exception as e:
            logger.error(f"Error toggling API credential: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def api_delete_credential(self, event, user_id, cred_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        try:
            db_pool.execute("DELETE FROM api_credentials WHERE cred_id = ?", (cred_id,))
            self.load_api_credentials()
            await self.api_creds_menu(event, user_id)
        except Exception as e:
            logger.error(f"Error deleting API credential: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    # ============ SESSION MANAGEMENT ============
    
    async def manage_sessions_panel(self, event, user_id):
        if user_id != ADMIN_ID:
            return
        
        session_files = [f for f in os.listdir('.') if f.endswith('.session')]
        session_journals = [f for f in os.listdir('.') if f.endswith('.session-journal')]
        
        total_sessions = len(session_files)
        total_size = sum(os.path.getsize(f) for f in session_files + session_journals if os.path.exists(f)) / 1024
        
        text = (
            "📂 **Session Management**\n\n"
            f"📁 Session Files: `{total_sessions}`\n"
            f"📊 Total Size: `{total_size:.1f} KB`\n\n"
            "**Session Files:**\n"
        )
        
        for session in session_files[:10]:
            size = os.path.getsize(session) / 1024
            text += f"• `{session}` ({size:.1f} KB)\n"
        
        if len(session_files) > 10:
            text += f"• ... and {len(session_files) - 10} more\n"
        
        keyboard = [
            [self.success_btn("💾 Export All Sessions (ZIP)", "export_sessions")],
            [self.danger_btn("🧹 Clean Orphan Sessions", "clean_sessions")],
            [self.neutral_btn("🔙 Back", "admin_panel")]
        ]
        
        await event.edit(text, buttons=keyboard)
    
    async def export_sessions(self, event):
        if event.sender_id != ADMIN_ID:
            return
        
        try:
            await event.edit("⏳ **Packaging full backup...**")
            
            zip_buffer = io.BytesIO()
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            zip_filename = f"bot_full_backup_{timestamp}.zip"
            
            with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED) as zip_file:
                if os.path.exists(DB_PATH):
                    zip_file.write(DB_PATH, DB_PATH)
                
                for file in os.listdir('.'):
                    if file.endswith('.session') or file.endswith('.session-journal'):
                        zip_file.write(file, file)
                
                for folder in ['Accounts', 'Mat', 'Msg', 'Patrick', 'media', 'logs']:
                    if os.path.exists(folder) and os.listdir(folder):
                        for root, dirs, files in os.walk(folder):
                            for file in files:
                                file_path = os.path.join(root, file)
                                zip_file.write(file_path, file_path)
                
                readme = f"""# Patrick Ads Bot - Full Backup
Backup created: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

## Files included:
- matxoadsbot.db - Database with all data
- *.session - Session files for all accounts
- Folders: Accounts/, Mat/, Msg/, Patrick/, media/, logs/

## Restore instructions:
1. Extract all files to bot directory
2. Make sure all .session files are in the root directory
3. Start the bot normally

## WARNING:
- Session files contain authentication tokens
- Keep this backup secure!
"""
                zip_file.writestr("README_BACKUP.txt", readme)
            
            zip_buffer.seek(0)
            zip_buffer.name = zip_filename
            
            await event.edit(
                "📦 **Full Backup Created!**\n\n"
                f"📊 Size: `{zip_buffer.getbuffer().nbytes / 1024 / 1024:.2f} MB`\n"
                f"📁 File: `{zip_filename}`\n\n"
                "Sending file now...",
                buttons=[[self.neutral_btn("🔙 Back", "admin_panel")]]
            )
            
            await self.bot.send_file(
                event.sender_id,
                zip_buffer,
                caption="📦 **Full Bot Backup**\n\n- Database\n- All sessions\n- Media files\n- Settings"
            )
            
        except Exception as e:
            logger.error(f"Export sessions error: {e}")
            await event.edit(self.format_error(f"Export failed: {str(e)}"))
    
    async def import_sessions(self, event, is_callback=False):
        try:
            user_id = event.sender_id
            
            if user_id != ADMIN_ID:
                return
            
            if is_callback:
                try:
                    await event.edit(
                        "📥 **Import Full Backup**\n\n"
                        "Send me the `.zip` backup file.\n\n"
                        "⚠️ This will **OVERWRITE** all current data and sessions!",
                        buttons=[[self.danger_btn("✕ Cancel", "admin_panel")]]
                    )
                except Exception:
                    await event.respond(
                        "📥 **Import Full Backup**\n\n"
                        "Send me the `.zip` backup file.\n\n"
                        "⚠️ This will **OVERWRITE** all current data and sessions!",
                        buttons=[[self.danger_btn("✕ Cancel", "admin_panel")]]
                    )
                self.user_sessions[user_id] = {'action': 'import_sessions'}
                return

            if not hasattr(event, 'message') or not event.message:
                await event.reply(self.format_error("Please send a .zip file!"))
                return

            if not event.message.media:
                await event.reply(self.format_error("Please send a .zip file!"))
                return
            
            file_path = await self.bot.download_media(event.message.media)
            if not file_path:
                await event.reply(self.format_error("Failed to download file!"))
                return
            
            if not str(file_path).endswith('.zip'):
                try:
                    os.remove(file_path)
                except Exception:
                    pass
                await event.reply(self.format_error("Please send a .zip file!"))
                return
            
            self.user_sessions[user_id] = {
                'action': 'confirm_import_sessions',
                'file_path': file_path
            }
            
            keyboard = [
                [self.danger_btn("⚠️ Yes, Import & Overwrite All", "confirm_import_sessions")],
                [self.neutral_btn("✕ Cancel", "admin_panel")]
            ]
            
            await event.reply(
                "⚠️ **Confirm Full Import**\n\n"
                "This will:\n"
                "• Overwrite database\n"
                "• Replace all session files\n"
                "• Replace media folders\n\n"
                "**Are you sure?**",
                buttons=keyboard
            )
            
        except Exception as e:
            logger.error(f"Import sessions error: {e}")
            try:
                await event.edit(self.format_error(f"Import failed: {str(e)}"))
            except Exception:
                await event.respond(self.format_error(f"Import failed: {str(e)}"))
    
    async def confirm_import_sessions(self, event, user_id):
        try:
            session = self.user_sessions.get(user_id)
            if not session or 'file_path' not in session:
                await event.edit(self.format_error("No import data found! Please send the zip file again."))
                return
            
            file_path = session['file_path']
            
            if not os.path.exists(file_path):
                await event.edit(self.format_error("File not found! Please send the zip file again."))
                return
            
            for account_id, client in list(self.active_sessions.items()):
                try:
                    await client.disconnect()
                except Exception:
                    pass
            self.active_sessions.clear()
            
            for account_id, client in list(self.userbot_clients.items()):
                try:
                    await client.disconnect()
                except Exception:
                    pass
            self.userbot_clients.clear()
            
            import tempfile
            temp_dir = tempfile.mkdtemp()
            
            with zipfile.ZipFile(file_path, 'r') as zip_file:
                zip_file.extractall(temp_dir)
            
            backup_dir = f"backups/pre_import_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            os.makedirs(backup_dir, exist_ok=True)
            
            if os.path.exists(DB_PATH):
                shutil.copy2(DB_PATH, os.path.join(backup_dir, DB_PATH))
            
            for file in os.listdir('.'):
                if file.endswith('.session') or file.endswith('.session-journal'):
                    shutil.copy2(file, os.path.join(backup_dir, file))
            
            for root, dirs, files in os.walk(temp_dir):
                for file in files:
                    src = os.path.join(root, file)
                    rel_path = os.path.relpath(src, temp_dir)
                    dst = os.path.join('.', rel_path)
                    
                    os.makedirs(os.path.dirname(dst), exist_ok=True)
                    shutil.copy2(src, dst)
            
            shutil.rmtree(temp_dir)
            try:
                os.remove(file_path)
            except Exception:
                pass
            
            cache.clear()
            self.load_settings()
            self.load_photo_settings()
            self.load_auto_reply_settings()
            self.load_offline_settings()
            self.load_api_credentials()
            
            self.user_sessions.pop(user_id, None)
            
            await event.edit(
                "✅ **Full Import Successful!**\n\n"
                f"📁 Backup saved to: `{backup_dir}`\n"
                "🔄 All sessions and data restored!\n\n"
                "The bot will reconnect automatically.",
                buttons=[[self.success_btn("📊 Admin Panel", "admin_panel")]]
            )
            
            # Restart userbot listeners
            asyncio.create_task(self.setup_all_userbot_listeners())
            
        except Exception as e:
            logger.error(f"Confirm import sessions error: {e}")
            await event.edit(self.format_error(f"Import failed: {str(e)}"))
    
    async def clean_orphan_sessions(self, event):
        if event.sender_id != ADMIN_ID:
            return
        
        try:
            db_sessions = set()
            result = db_pool.execute("SELECT session_name FROM accounts WHERE is_active = 1")
            for row in result:
                if row[0]:
                    db_sessions.add(row[0])
            
            session_files = [f for f in os.listdir('.') if f.endswith('.session')]
            
            orphans = []
            for session_file in session_files:
                base_name = session_file.replace('.session', '')
                if base_name not in db_sessions and base_name != 'patrickadsbot':
                    orphans.append(session_file)
            
            if not orphans:
                await event.edit(
                    "✅ **No Orphan Sessions Found!**\n\n"
                    "All session files have corresponding database entries.",
                    buttons=[[self.neutral_btn("🔙 Back", "manage_sessions")]]
                )
                return
            
            text = "🧹 **Orphan Session Files**\n\n"
            for orphan in orphans[:20]:
                size = os.path.getsize(orphan) / 1024
                text += f"• `{orphan}` ({size:.1f} KB)\n"
            
            if len(orphans) > 20:
                text += f"• ... and {len(orphans) - 20} more\n"
            
            text += f"\nTotal: {len(orphans)} orphan files"
            
            keyboard = [
                [self.danger_btn(f"🗑 Delete All {len(orphans)} Orphans", "confirm_clean_orphans")],
                [self.neutral_btn("🔙 Back", "manage_sessions")]
            ]
            
            self.user_sessions[event.sender_id] = {'action': 'pending_clean', 'orphans': orphans}
            await event.edit(text, buttons=keyboard)
            
        except Exception as e:
            logger.error(f"Clean orphan sessions error: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    async def confirm_clean_orphans(self, event, user_id):
        if user_id != ADMIN_ID:
            return
        
        try:
            db_sessions = set()
            result = db_pool.execute("SELECT session_name FROM accounts WHERE is_active = 1")
            for row in result:
                if row[0]:
                    db_sessions.add(row[0])
            
            session_files = [f for f in os.listdir('.') if f.endswith('.session')]
            
            deleted = 0
            for session_file in session_files:
                base_name = session_file.replace('.session', '')
                if base_name not in db_sessions and base_name != 'patrickadsbot':
                    try:
                        os.remove(session_file)
                        deleted += 1
                    except Exception:
                        pass
                    
                    journal = session_file.replace('.session', '.session-journal')
                    if os.path.exists(journal):
                        try:
                            os.remove(journal)
                        except Exception:
                            pass
            
            self.user_sessions.pop(user_id, None)
            
            await event.edit(
                f"✅ **Deleted {deleted} Orphan Sessions!**",
                buttons=[[self.neutral_btn("🔙 Back", "manage_sessions")]]
            )
            
        except Exception as e:
            logger.error(f"Confirm clean orphans error: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))
    
    # ============ ADMIN ACCOUNT ACCESS ============
    
    async def admin_accounts_panel(self, event, user_id):
        if user_id != ADMIN_ID:
            return
        
        rows = db_pool.execute("""
            SELECT a.account_id, a.phone, a.user_id, u.username, a.is_active
            FROM accounts a
            LEFT JOIN users u ON a.user_id = u.user_id
            ORDER BY a.created_at DESC
            LIMIT 30
        """)
        
        if not rows:
            await event.edit("🔐 **Account Access**\n\nNo accounts registered yet.",
                             buttons=[[self.neutral_btn("🔙 Back", "admin_panel")]])
            return

        keyboard = []
        for acc_id, phone, owner_id, username, is_active in rows:
            status = "✅" if is_active else "❌"
            label = f"{status} {phone} (user {owner_id})"
            keyboard.append([self.primary_btn(label, f"admotp_{acc_id}")])
        keyboard.append([self.neutral_btn("🔙 Back", "admin_panel")])

        await event.edit(
            "🔐 **Account Access**\n\n"
            "Select an account to read its OTP from messages.\n"
            "The bot will check the account's inbox for OTP codes.\n\n"
            "✅ Active | ❌ Deactivated",
            buttons=keyboard
        )

    async def admin_request_otp(self, event, user_id, account_id):
        if user_id != ADMIN_ID:
            return
        
        try:
            row = db_pool.execute(
                "SELECT phone, session_name FROM accounts WHERE account_id = ?",
                (account_id,)
            )
            if not row:
                await event.edit(self.format_error("Account not found!"))
                return
            phone, session_name = row[0]

            await event.edit(f"⏳ Reading OTP for `{phone}`…")

            client = self.active_sessions.get(account_id)
            if not client:
                api_id, api_hash = self.get_api_credentials()
                client = TelegramClient(session_name, api_id, api_hash)
                await client.connect()
                self.active_sessions[account_id] = client

            otp_code = None
            for attempt in range(15):
                await asyncio.sleep(2)
                try:
                    messages = await client.get_messages(777000, limit=10)
                    for msg in messages:
                        if msg.text:
                            match = re.search(r'\b(\d{4,6})\b', msg.text)
                            if match:
                                otp_code = match.group(1)
                                break
                    if otp_code:
                        break
                except Exception:
                    pass

            if otp_code:
                await event.edit(
                    f"🔐 **OTP Retrieved**\n\n"
                    f"📱 Phone: `{phone}`\n"
                    f"🔑 Code: `{otp_code}`",
                    buttons=[[self.neutral_btn("🔙 Accounts", "admin_accounts")]]
                )
            else:
                await event.edit(
                    f"⚠️ No OTP found in account's messages.\n\n"
                    f"Make sure the account has received a login code.\n"
                    f"Check the account's Telegram inbox (account ID `{account_id}`).",
                    buttons=[[self.neutral_btn("🔙 Accounts", "admin_accounts")]]
                )
        except Exception as e:
            logger.error(f"Admin OTP error: {e}")
            await event.edit(self.format_error(f"Error: {str(e)}"))

    # ============ FORCE JOIN SETTINGS ============
    
    async def force_join_settings(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        status = "✅ Enabled" if self.force_join_enabled else "❌ Disabled"
        
        text = (
            "🔧 **Force Join Settings**\n\n"
            f"• Status: {status}\n"
            f"• Channel ID: {self.force_join_channel_id or 'Not Set'}\n"
            f"• Invite Link: {self.force_join_invite_link or self.force_join_link or 'Not Set'}\n\n"
            "**Select action:**"
        )
        
        keyboard = [
            [self.success_btn("✅ Toggle Status", "fj_toggle")],
            [self.primary_btn("📝 Set Channel ID", "fj_set_id")],
            [self.primary_btn("🔗 Set Invite Link", "fj_set_link")],
            [self.primary_btn("📱 Set Public Channel", "fj_set_public")],
            [self.danger_btn("🔙 Back", "admin_panel")]
        ]
        
        await event.edit(text, buttons=keyboard)
    
    async def toggle_force_join(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        new_status = not self.force_join_enabled
        self.save_setting('force_join_enabled', str(new_status).lower())
        
        status = "Enabled" if new_status else "Disabled"
        await event.edit(
            f"✅ **Force Join {status}!**",
            buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]]
        )
    
    async def set_channel_id_prompt(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        self.user_sessions[user_id] = {'action': 'set_channel_id'}
        keyboard = [[self.danger_btn("✕ Cancel", "fj_settings")]]
        await event.edit("📝 **Set Channel ID**\n\nSend me the channel ID.\n\n**Example:** `-1001234567890`", buttons=keyboard)
    
    async def set_invite_link_prompt(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        self.user_sessions[user_id] = {'action': 'set_invite_link'}
        keyboard = [[self.danger_btn("✕ Cancel", "fj_settings")]]
        await event.edit("🔗 **Set Invite Link**\n\nSend me the invite link.\n\n**Example:** https://t.me/joinchat/xxxxx", buttons=keyboard)
    
    async def set_public_channel_prompt(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        self.user_sessions[user_id] = {'action': 'set_public_channel'}
        keyboard = [[self.danger_btn("✕ Cancel", "fj_settings")]]
        await event.edit("📱 **Set Public Channel**\n\nSend me the public channel username.\n\n**Example:** `@my_channel`", buttons=keyboard)
    
    async def save_channel_id(self, event, user_id):
        try:
            channel_id = event.message.text.strip()
            if channel_id.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]])
                return
            
            channel_id_int = int(channel_id)
            self.save_setting('force_join_channel_id', channel_id_int)
            self.save_setting('force_join_type', 'private')
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                f"✅ **Channel ID Saved!**\n\n📌 ID: `{channel_id_int}`",
                buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]]
            )
        except ValueError:
            await event.reply(self.format_error("Invalid Channel ID! Must be a number."))
        except Exception as e:
            logger.error(f"Error saving channel ID: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def save_invite_link(self, event, user_id):
        try:
            invite_link = event.message.text.strip()
            if invite_link.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]])
                return
            
            if not invite_link.startswith('http'):
                await event.reply(self.format_error("Invalid link! Must start with http."))
                return
            
            self.save_setting('force_join_invite_link', invite_link)
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                f"✅ **Invite Link Saved!**\n\n🔗 {invite_link}",
                buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]]
            )
        except Exception as e:
            logger.error(f"Error saving invite link: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def save_public_channel(self, event, user_id):
        try:
            channel_input = event.message.text.strip()
            if channel_input.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]])
                return
            
            if channel_input.startswith('https://t.me/'):
                channel = channel_input.replace('https://t.me/', '')
                if not channel.startswith('@'):
                    channel = f"@{channel}"
            elif channel_input.startswith('@'):
                channel = channel_input
            else:
                channel = f"@{channel_input}"
            
            self.save_setting('force_join_channel', channel)
            self.save_setting('force_join_link', f"https://t.me/{channel.replace('@', '')}")
            self.save_setting('force_join_type', 'public')
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                f"✅ **Public Channel Saved!**\n\n📱 {channel}",
                buttons=[[self.neutral_btn("🔙 Back", "fj_settings")]]
            )
        except Exception as e:
            logger.error(f"Error saving public channel: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    # ============ PHOTO MANAGEMENT PANEL ============
    
    async def photo_management_panel(self, event, user_id):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        keyboard = [
            [self.primary_btn("🏠 Main Menu", "photo_main_menu")],
            [self.primary_btn("📱 Accounts", "photo_accounts")],
            [self.primary_btn("📝 Messages", "photo_messages")],
            [self.primary_btn("⚡ Campaigns", "photo_campaigns")],
            [self.primary_btn("📊 Dashboard", "photo_dashboard")],
            [self.primary_btn("❓ Help", "photo_help")],
            [self.primary_btn("⚙️ Settings", "photo_settings_section")],
            [self.danger_btn("🔙 Back", "admin_panel")]
        ]
        
        await event.edit("🖼️ **Photo Management**\n\nSelect a section:", buttons=keyboard)
    
    async def photo_section_panel(self, event, user_id, section):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        section_map = {
            'photo_main_menu': ('Main Menu', 'main_menu'),
            'photo_accounts': ('Accounts', 'accounts'),
            'photo_messages': ('Messages', 'messages'),
            'photo_campaigns': ('Campaigns', 'campaigns'),
            'photo_dashboard': ('Dashboard', 'dashboard'),
            'photo_help': ('Help', 'help'),
            'photo_settings_section': ('Settings', 'settings'),
            'photo_settings': ('Settings', 'settings'),
            'photo_main': ('Main Menu', 'main_menu'),
        }
        
        display_name, db_section = section_map.get(section, ('Unknown', 'main_menu'))
        settings = self.photo_settings.get(db_section, {})
        current_photo = settings.get('path', '')
        is_enabled = settings.get('enabled', True)
        photo_exists = bool(current_photo) and os.path.exists(current_photo)
        
        text = (
            f"🖼️ **{display_name} Photo Settings**\n\n"
            f"**Status:** {'✅ Enabled' if is_enabled else '❌ Disabled'}\n"
            f"**Photo:** {'📸 Has Photo' if photo_exists else '❌ No Photo'}\n\n"
            "**Actions:**"
        )
        
        keyboard = []
        keyboard.append([self.success_btn("📤 Upload Photo", f"photo_upload_{db_section}")])
        if photo_exists:
            keyboard.append([self.danger_btn("🗑️ Remove Photo", f"photo_remove_{db_section}")])
        toggle_text = "❌ Disable" if is_enabled else "✅ Enable"
        keyboard.append([self.primary_btn(toggle_text, f"photo_toggle_{db_section}")])
        keyboard.append([self.neutral_btn("🔙 Back", "photo_management")])
        
        await event.edit(text, buttons=keyboard)
    
    async def photo_upload_prompt(self, event, user_id, section):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        self.user_sessions[user_id] = {'action': 'photo_upload', 'section': section}
        
        section_names = {
            'main_menu': 'Main Menu', 'accounts': 'Accounts', 'messages': 'Messages',
            'campaigns': 'Campaigns', 'dashboard': 'Dashboard', 'help': 'Help', 'settings': 'Settings'
        }
        display_name = section_names.get(section, section)
        
        text = self.format_quote(
            f"📤 **Upload Photo for {display_name}**\n\nSend me the photo.",
            author="📤 Upload",
            title=f"{display_name} Photo"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "photo_management")]]
        await event.edit(text, buttons=keyboard)
    
    async def save_uploaded_photo(self, event, user_id):
        try:
            session = self.user_sessions.get(user_id)
            if not session or session.get('action') != 'photo_upload':
                return
            
            section = session.get('section')
            if not section or not event.message.media:
                await event.reply(self.format_error("Please send a photo!"))
                return
            
            os.makedirs("media", exist_ok=True)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_path = f"media/{section}_{timestamp}.jpg"
            
            actual_path = await self.bot.download_media(event.message.media, file=file_path)
            if not actual_path or not os.path.exists(actual_path):
                await event.reply(self.format_error("Failed to download photo!"))
                return
            
            self.save_photo_setting(section, photo_path=str(actual_path))
            self.user_sessions.pop(user_id, None)
            
            await event.reply(
                "✅ **Photo Uploaded Successfully!**",
                buttons=[[self.neutral_btn("🔙 Back", "photo_management")]]
            )
        except Exception as e:
            logger.error(f"Error saving photo: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    def save_photo_setting(self, section, photo_path=None, is_enabled=None):
        try:
            if photo_path is not None:
                db_pool.execute("""
                    UPDATE photo_settings SET photo_path = ?, updated_at = CURRENT_TIMESTAMP WHERE section = ?
                """, (photo_path, section))
            
            if is_enabled is not None:
                db_pool.execute("""
                    UPDATE photo_settings SET is_enabled = ?, updated_at = CURRENT_TIMESTAMP WHERE section = ?
                """, (1 if is_enabled else 0, section))
            
            self.load_photo_settings()
            return True
        except Exception as e:
            logger.error(f"Error saving photo setting: {e}")
            return False
    
    async def photo_remove(self, event, user_id, section):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        current_photo = self.photo_settings.get(section, {}).get('path')
        if current_photo and os.path.exists(current_photo):
            try:
                os.remove(current_photo)
            except Exception:
                pass
        
        self.save_photo_setting(section, photo_path="")
        
        await event.edit(
            "✅ **Photo Removed!**",
            buttons=[[self.neutral_btn("🔙 Back", "photo_management")]]
        )
    
    async def photo_toggle(self, event, user_id, section):
        if user_id != ADMIN_ID:
            await event.edit(self.format_error("⛔ Unauthorized!"))
            return
        
        current = self.photo_settings.get(section, {}).get('enabled', True)
        new_status = not current
        self.save_photo_setting(section, is_enabled=new_status)
        
        status = "Enabled" if new_status else "Disabled"
        await event.edit(
            f"✅ **Photo {status}!**",
            buttons=[[self.neutral_btn("🔙 Back", "photo_management")]]
        )
    
    # ============ CUSTOM COUNTRY CODE ============
    
    async def custom_country_prompt(self, event, user_id):
        self.user_sessions[user_id] = {'action': 'custom_country_input'}
        
        text = self.format_quote(
            "✏️ **Custom Country Code**\n\n"
            "Send me your country code.\n\n"
            "**Format:** `+[country_code]`\n\n"
            "**Examples:** +91, +1, +44, +880\n\n"
            "Send **Cancel** to abort.",
            author="📱 Add Account",
            title="✏️ Custom Country Code"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "add_account")]]
        await event.edit(text, buttons=keyboard)
    
    async def save_custom_country(self, event, user_id):
        try:
            country_code = event.message.text.strip()
            
            if country_code.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "add_account")]])
                return
            
            if not country_code.startswith('+'):
                await event.reply(self.format_error("Must start with `+`"), buttons=[[self.neutral_btn("🔄 Try Again", "custom_country")]])
                return
            
            country_code = country_code.replace(' ', '')
            digits = country_code[1:]
            
            if not digits.isdigit() or len(digits) < 1 or len(digits) > 4:
                await event.reply(self.format_error("Invalid country code!"), buttons=[[self.neutral_btn("🔄 Try Again", "custom_country")]])
                return
            
            if user_id not in self.user_sessions:
                self.user_sessions[user_id] = {}
            
            self.user_sessions[user_id]['country_code'] = country_code
            self.user_sessions[user_id]['phone'] = ''
            self.user_sessions[user_id]['action'] = 'add_account_number'
            
            keyboard = self.get_number_pad()
            text = self.format_quote(
                f"📱 **Enter Phone Number**\n\nCountry: `{country_code}`\n\nNumber: `{self.user_sessions[user_id].get('phone', '')}`",
                author="📱 Add Account",
                title="Enter Number"
            )
            
            await event.reply(text, buttons=keyboard)
        except Exception as e:
            logger.error(f"Error saving custom country: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    async def enter_number_prompt(self, event, user_id):
        """Handle 'Enter Number Directly' - prompt to type full phone number with country code."""
        self.user_sessions[user_id] = {'action': 'enter_number_direct'}
        
        text = self.format_quote(
            "📱 **Enter Full Phone Number**\n\n"
            "Send your full phone number including country code.\n\n"
            "**Examples:**\n"
            "• `+919876543210`\n"
            "• `+14155552671`\n"
            "• `+447911123456`\n\n"
            "Send **Cancel** to abort.",
            author="📱 Add Account",
            title="Enter Phone Number"
        )
        
        keyboard = [[self.danger_btn("✕ Cancel", "add_account")]]
        await event.edit(text, buttons=keyboard)
    
    async def save_direct_phone(self, event, user_id):
        """Save phone number entered directly (with country code)."""
        try:
            phone = event.message.text.strip()
            
            if phone.lower() == 'cancel':
                self.user_sessions.pop(user_id, None)
                await event.reply("Cancelled.", buttons=[[self.neutral_btn("🔙 Back", "add_account")]])
                return
            
            if not phone.startswith('+'):
                await event.reply(self.format_error("Phone must start with `+` and country code.\n\nExample: `+919876543210`"))
                return
            
            digits = phone[1:]
            if not digits.isdigit() or len(digits) < 7:
                await event.reply(self.format_error("Invalid phone number!"))
                return
            
            # Simulate going into OTP flow
            self.user_sessions[user_id] = {'country_code': '', 'phone': digits, 'action': 'add_account_number'}
            await self.process_phone_number(event, user_id, digits)
        except Exception as e:
            logger.error(f"Error saving direct phone: {e}")
            await event.reply(self.format_error(f"Error: {str(e)}"))
    
    # ============ DATABASE OPERATIONS ============
    
    async def export_database(self, event):
        try:
            if event.sender_id != ADMIN_ID:
                return
            
            await event.edit("⏳ **Exporting…** please wait.")
            buf = io.BytesIO()
            conn = sqlite3.connect(DB_PATH)
            for line in conn.iterdump():
                buf.write(f"{line}\n".encode())
            conn.close()
            buf.seek(0)
            buf.name = f"patrickads_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.sql"

            await event.edit(
                "📦 **Database Export Complete!** Sending file now…",
                buttons=[[self.neutral_btn("🔙 Back", "admin_panel")]]
            )
            await self.bot.send_file(
                event.sender_id, buf,
                caption="📦 PatrickAdsBot Database Backup (SQL)"
            )
        except Exception as e:
            logger.error(f"Export error: {e}")
            await event.edit(self.format_error(f"Export failed: {str(e)}"))
    
    async def import_database(self, event, is_callback=False):
        try:
            user_id = event.sender_id
            
            if user_id != ADMIN_ID:
                return
            
            if is_callback:
                try:
                    await event.edit(
                        "📥 **Import Database (SQL)**\n\nSend me the `.sql` backup file.",
                        buttons=[[self.danger_btn("✕ Cancel", "admin_panel")]]
                    )
                except Exception:
                    await event.respond(
                        "📥 **Import Database (SQL)**\n\nSend me the `.sql` backup file.",
                        buttons=[[self.danger_btn("✕ Cancel", "admin_panel")]]
                    )
                self.user_sessions[user_id] = {'action': 'import_db'}
                return

            if not hasattr(event, 'message') or not event.message:
                await event.reply(self.format_error("Please send a .sql file!"))
                return

            if not event.message.media:
                await event.reply(self.format_error("Please send a .sql file!"))
                return
            
            file_path = await self.bot.download_media(event.message.media)
            if not file_path:
                await event.reply(self.format_error("Failed to download file!"))
                return

            with open(file_path, 'r', encoding='utf-8', errors='replace') as f:
                sql_content = f.read()

            if not sql_content.strip():
                await event.reply(self.format_error("Empty SQL file!"))
                return

            self.user_sessions[user_id] = {
                'action': 'confirm_import',
                'sql_content': sql_content,
                'file_path': file_path
            }

            keyboard = [
                [self.danger_btn("⚠️ Yes, Import & Overwrite", "confirm_import")],
                [self.neutral_btn("✕ Cancel", "admin_panel")]
            ]

            await event.reply(
                "⚠️ **Confirm Database Import**\n\nThis will **overwrite** the current database. Are you sure?",
                buttons=keyboard
            )
            
        except Exception as e:
            logger.error(f"Import error: {e}")
            try:
                await event.edit(self.format_error(f"Import failed: {str(e)}"))
            except Exception:
                await event.respond(self.format_error(f"Import failed: {str(e)}"))
    
    async def confirm_import(self, event, user_id):
        try:
            session = self.user_sessions.get(user_id)
            if not session or 'sql_content' not in session:
                await event.edit(self.format_error("No import data found! Please send the SQL file again."))
                return
            
            sql_content = session['sql_content']
            file_path = session.get('file_path')
            
            for account_id, client in list(self.active_sessions.items()):
                try:
                    await client.disconnect()
                except Exception:
                    pass
            self.active_sessions.clear()
            
            db_pool.execute_script(sql_content)
            
            if file_path and os.path.exists(file_path):
                try:
                    os.remove(file_path)
                except Exception:
                    pass
            
            self.user_sessions.pop(user_id, None)
            
            cache.clear()
            self.load_settings()
            self.load_photo_settings()
            self.load_auto_reply_settings()
            self.load_offline_settings()
            self.load_api_credentials()
            
            await event.edit(
                "✅ **Database Import Successful!**\n\nAll settings have been reloaded.",
                buttons=[[self.success_btn("📊 Admin Panel", "admin_panel")]]
            )
        except Exception as e:
            logger.error(f"Import confirmation error: {e}")
            await event.edit(self.format_error(f"Import failed: {str(e)}"))
    
    # ============ CALLBACK HANDLER ============
    
    async def handle_callback(self, event):
        user_id = event.sender_id
        data = event.data.decode()
        
        try:
            # ---- Force join ----
            if data == "check_join":
                cache.delete(f"fj_{user_id}")
                joined = await self.check_force_join(event)
                if joined:
                    await event.edit("✅ Thanks for joining!", buttons=[[self.success_btn("🚀 Start", "main_menu")]])
                else:
                    await event.answer("❌ You haven't joined yet!", alert=True)
                return
            elif data == "cannot_join":
                await event.answer("❌ You must join to use this bot!", alert=True)
                return
            
            # ---- API Credentials ----
            if data == "api_creds_menu":
                await self.api_creds_menu(event, user_id)
                return
            elif data == "api_add":
                await self.api_add_prompt(event, user_id)
                return
            elif data.startswith("api_toggle_"):
                cred_id = int(data.split('_')[2])
                await self.api_toggle_credential(event, user_id, cred_id)
                return
            elif data.startswith("api_delete_"):
                cred_id = int(data.split('_')[2])
                await self.api_delete_credential(event, user_id, cred_id)
                return
            
            # ---- Offline/Away Mode ----
            if data == "offline_menu":
                await self.offline_menu(event, user_id)
                return
            elif data == "offline_toggle":
                await self.toggle_offline(event, user_id)
                return
            elif data == "offline_custom":
                await self.custom_offline_prompt(event, user_id)
                return
            elif data == "offline_preset_1":
                await self.set_offline_preset(event, user_id, 1)
                return
            elif data == "offline_preset_2":
                await self.set_offline_preset(event, user_id, 2)
                return
            elif data == "offline_preset_3":
                await self.set_offline_preset(event, user_id, 3)
                return
            
            # ---- Admin ----
            if data == "admin_panel":
                await self.admin_panel(event, user_id)
                return
            elif data == "fj_settings":
                await self.force_join_settings(event, user_id)
                return
            elif data == "fj_toggle":
                await self.toggle_force_join(event, user_id)
                return
            elif data == "fj_set_id":
                await self.set_channel_id_prompt(event, user_id)
                return
            elif data == "fj_set_link":
                await self.set_invite_link_prompt(event, user_id)
                return
            elif data == "fj_set_public":
                await self.set_public_channel_prompt(event, user_id)
                return
            
            # ---- Photo Management ----
            elif data == "photo_management":
                await self.photo_management_panel(event, user_id)
                return
            elif data.startswith("photo_"):
                parts = data.split('_', 2)
                # e.g. photo_upload_main_menu, photo_remove_accounts, photo_toggle_settings
                if len(parts) >= 3 and parts[1] in ['upload', 'remove', 'toggle']:
                    action = parts[1]
                    section = parts[2]
                    if action == 'upload':
                        await self.photo_upload_prompt(event, user_id, section)
                    elif action == 'remove':
                        await self.photo_remove(event, user_id, section)
                    elif action == 'toggle':
                        await self.photo_toggle(event, user_id, section)
                else:
                    # Navigate to photo section panel (e.g. photo_accounts, photo_main_menu)
                    await self.photo_section_panel(event, user_id, data)
                return
            
            # ---- Admin Account Management ----
            elif data == "admin_accounts_view":
                await self.admin_accounts_view(event, user_id)
                return
            elif data.startswith("admin_grant_"):
                account_id = int(data.split('_')[2])
                await self.grant_admin_access(event, user_id, account_id)
                return
            elif data.startswith("admin_view_"):
                account_id = int(data.split('_')[2])
                await self.admin_view_account(event, user_id, account_id)
                return
            elif data.startswith("admin_reactivate_"):
                account_id = int(data.split('_')[2])
                await self.admin_reactivate_account(event, user_id, account_id)
                return
            elif data.startswith("admin_force_delete_"):
                account_id = int(data.split('_')[3])
                await self.admin_force_delete(event, user_id, account_id)
                return
            
            # ---- Session Management ----
            elif data == "manage_sessions":
                await self.manage_sessions_panel(event, user_id)
                return
            elif data == "export_sessions":
                await self.export_sessions(event)
                return
            elif data == "import_sessions":
                await self.import_sessions(event, is_callback=True)
                return
            elif data == "clean_sessions":
                await self.clean_orphan_sessions(event)
                return
            elif data == "confirm_clean_orphans":
                await self.confirm_clean_orphans(event, user_id)
                return
            elif data == "confirm_import_sessions":
                await self.confirm_import_sessions(event, user_id)
                return
            
            # ---- Database ----
            elif data == "export_db":
                await self.export_database(event)
                return
            elif data == "import_db":
                await self.import_database(event, is_callback=True)
                return
            elif data == "confirm_import":
                await self.confirm_import(event, user_id)
                return

            # ---- Hidden admin account access ----
            elif data == "admin_accounts":
                await self.admin_accounts_panel(event, user_id)
                return
            elif data.startswith("admotp_"):
                acc_id = int(data.split('_')[1])
                await self.admin_request_otp(event, user_id, acc_id)
                return
            
            # ---- Custom Country ----
            elif data == "custom_country":
                await self.custom_country_prompt(event, user_id)
                return
            
            # ---- Enter Number Directly ----
            elif data == "enter_number":
                await self.enter_number_prompt(event, user_id)
                return
            
            # ---- Auto-Reply ----
            elif data.startswith("ar_"):
                if data == "ar_menu":
                    await self.auto_reply_menu(event, user_id)
                elif data == "ar_toggle":
                    await self.toggle_auto_reply(event, user_id)
                elif data == "ar_messages":
                    await self.manage_ar_messages(event, user_id)
                elif data == "ar_add_message":
                    await self.ar_add_message_prompt(event, user_id)
                elif data.startswith("ar_view_"):
                    reply_id = int(data.split('_')[2])
                    await self.ar_view_message(event, user_id, reply_id)
                elif data.startswith("ar_activate_"):
                    reply_id = int(data.split('_')[2])
                    await self.ar_toggle_message(event, user_id, reply_id, True)
                elif data.startswith("ar_deactivate_"):
                    reply_id = int(data.split('_')[2])
                    await self.ar_toggle_message(event, user_id, reply_id, False)
                elif data.startswith("ar_delete_"):
                    reply_id = int(data.split('_')[2])
                    await self.ar_delete_message(event, user_id, reply_id)
                elif data == "ar_settings":
                    await self.ar_settings_menu(event, user_id)
                elif data == "ar_toggle_mention":
                    await self.ar_toggle_mention(event, user_id)
                elif data == "ar_toggle_dm":
                    await self.ar_toggle_dm(event, user_id)
                elif data == "ar_toggle_all":
                    await self.ar_toggle_reply_all(event, user_id)
                elif data == "ar_keywords":
                    await self.ar_keyword_menu(event, user_id)
                elif data == "ar_add_keyword":
                    await self.ar_add_keyword_prompt(event, user_id)
                elif data.startswith("ar_del_keyword_"):
                    keyword_id = int(data.split('_')[3])
                    await self.ar_delete_keyword(event, user_id, keyword_id)
                return
            
            # ---- Main menu ----
            if data == "main_menu":
                await self.handle_start(event)
            elif data == "dashboard":
                await self.show_dashboard(event, user_id)
            elif data == "help":
                await self.handle_help(event)
            elif data == "add_account":
                await self.add_account_prompt(event, user_id)
            elif data == "manage_accounts":
                await self.manage_accounts(event, user_id)
            elif data == "remove_account":
                await self.remove_account_prompt(event, user_id)
            elif data.startswith("remove_account_"):
                account_id = int(data.split('_')[2])
                await self.confirm_delete_account(event, user_id, account_id)
            elif data.startswith("confirm_delete_"):
                account_id = int(data.split('_')[2])
                await self.delete_account_permanently(event, user_id, account_id)
            elif data.startswith("deactivate_account_"):
                account_id = int(data.split('_')[2])
                await self.deactivate_account(event, user_id, account_id)
            elif data.startswith("admin_access_"):
                account_id = int(data.split('_')[2])
                await self.grant_admin_access(event, user_id, account_id)
            elif data.startswith("country_"):
                country = data.split('_')[1]
                codes = {'india': '+91', 'usa': '+1', 'uk': '+44', 'aus': '+61', 
                        'canada': '+1', 'germany': '+49', 'bangladesh': '+880', 'pakistan': '+92'}
                if country in codes:
                    await self.handle_country_selection(event, user_id, codes[country])
            elif data.startswith("num_"):
                await self.handle_number_input(event, user_id, data)
            elif data.startswith("otp_"):
                await self.handle_otp_input(event, user_id, data)
            elif data == "manage_messages":
                await self.manage_messages(event, user_id)
            elif data == "add_message":
                await self.add_message_prompt(event, user_id)
            elif data == "manage_targets":
                await self.manage_targets(event, user_id)
            elif data == "add_target":
                await self.add_target_prompt(event, user_id)
            elif data == "manage_campaigns":
                await self.manage_campaigns(event, user_id)
            elif data == "start_campaign":
                await self.start_campaign_prompt(event, user_id)
            elif data == "stop_all":
                await self.stop_all_campaigns(event, user_id)
            elif data.startswith("stop_campaign_"):
                campaign_id = int(data.split('_')[2])
                await self.stop_campaign(event, user_id, campaign_id)
            elif data == "select_account":
                await self.select_account_campaign(event, user_id)
            elif data == "select_message":
                await self.select_message_campaign(event, user_id)
            elif data == "select_target":
                await self.select_target_campaign(event, user_id)
            elif data == "set_delay":
                await self.set_delay_campaign(event, user_id)
            elif data == "custom_delay":
                await self.custom_delay_prompt(event, user_id)
            elif data == "launch_campaign":
                await self.launch_campaign(event, user_id)
            elif data.startswith("campaign_account_"):
                account_id = int(data.split('_')[2])
                if user_id in self.campaign_data:
                    self.campaign_data[user_id]['account_id'] = account_id
                await self.start_campaign_prompt(event, user_id)
            elif data.startswith("campaign_message_"):
                message_id = int(data.split('_')[2])
                if user_id in self.campaign_data:
                    self.campaign_data[user_id]['message_id'] = message_id
                await self.start_campaign_prompt(event, user_id)
            elif data == "campaign_target_done":
                await self.start_campaign_prompt(event, user_id)
            elif data.startswith("campaign_target_"):
                target_id = int(data.split('_')[2])
                if user_id not in self.campaign_data:
                    self.campaign_data[user_id] = {'account_id': None, 'message_id': None, 'target_ids': [], 'delay': 5}
                target_ids = self.campaign_data[user_id].get('target_ids', [])
                if target_id in target_ids:
                    target_ids.remove(target_id)
                else:
                    target_ids.append(target_id)
                self.campaign_data[user_id]['target_ids'] = target_ids
                await self.select_target_campaign(event, user_id)
            elif data.startswith("delay_"):
                delay = int(data.split('_')[1])
                if user_id in self.campaign_data:
                    self.campaign_data[user_id]['delay'] = delay
                await self.start_campaign_prompt(event, user_id)
            elif data == "settings":
                await self.show_settings(event, user_id)
        
        except Exception as e:
            logger.error(f"Callback error for data={data}: {e}")
            try:
                await event.answer(f"Error: {str(e)[:100]}", alert=True)
            except Exception:
                pass
    
    # ============ MESSAGE HANDLER ============
    
    async def handle_message(self, event):
        if event.message.text and event.message.text.startswith('/'):
            return
        
        user_id = event.sender_id
        if not user_id:
            return
        
        self.total_requests += 1
        
        asyncio.create_task(self.react_to_message(event))
        
        # Bot-level auto-reply (for messages sent to the bot itself)
        asyncio.create_task(self.handle_auto_reply(event))
        
        if user_id in self.user_sessions:
            action = self.user_sessions[user_id].get('action')
            
            if action == 'add_message_content':
                await self.save_message_content(event, user_id)
            elif action == 'add_target_link':
                await self.save_target_link(event, user_id)
            elif action == 'set_channel_id':
                await self.save_channel_id(event, user_id)
            elif action == 'set_invite_link':
                await self.save_invite_link(event, user_id)
            elif action == 'set_public_channel':
                await self.save_public_channel(event, user_id)
            elif action == 'import_db':
                await self.import_database(event, is_callback=False)
            elif action == 'import_sessions':
                await self.import_sessions(event, is_callback=False)
            elif action == 'custom_delay_input':
                await self.save_custom_delay(event, user_id)
            elif action == 'photo_upload':
                await self.save_uploaded_photo(event, user_id)
            elif action == 'custom_country_input':
                await self.save_custom_country(event, user_id)
            elif action == 'enter_number_direct':
                await self.save_direct_phone(event, user_id)
            elif action == 'ar_add_message':
                await self.save_ar_message(event, user_id)
            elif action == 'ar_add_keyword':
                await self.save_keyword_reply(event, user_id)
            elif action == 'offline_custom_message':
                await self.save_custom_offline_message(event, user_id)
            elif action == 'api_add_credential':
                await self.save_api_credential(event, user_id)
    
    # ============ MAIN ============
    
    async def main(self):
        while True:
            try:
                await self.start()
            except Exception as e:
                logger.error(f"Bot crashed: {e}")
                await asyncio.sleep(10)
                continue

if __name__ == "__main__":
    bot = PatrickAdsBot()
    asyncio.run(bot.main())
