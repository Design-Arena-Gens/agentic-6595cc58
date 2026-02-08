"""
╔═══════════════════════════════════════════════════════════════╗
║           TELEGRAM FILE STORE BOT - GOD LEVEL                 ║
║                 @ruhivig85 - Premium Edition                  ║
║           High-Performance Asynchronous Architecture          ║
╚═══════════════════════════════════════════════════════════════╝

Features:
- File Storage with Permanent Encoded Links
- Batch Mode (Multiple Files → Single Link)
- Link Editor (Add/Edit/Delete files)
- Force Subscribe System
- Advanced Admin Panel (Broadcast, Stats, Ban/Unban, Backup)
- God Level UI/UX with Aesthetic Design
- MongoDB Integration for Permanent Storage
- Handles Massive Traffic with Asyncio
"""

# ═══════════════════════════════════════════════════════════════
# SECTION 1: IMPORTS & DEPENDENCIES
# ═══════════════════════════════════════════════════════════════

import asyncio
import os
import sys
import re
import base64
import json
import time
import logging
import hashlib
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Union, Any
from functools import wraps
from urllib.parse import quote, unquote

# Pyrogram Imports
from pyrogram import Client, filters, enums
from pyrogram.types import (
    Message,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    CallbackQuery,
    User,
    Chat,
    ChatPrivileges
)
from pyrogram.errors import (
    FloodWait,
    UserIsBlocked,
    InputUserDeactivated,
    PeerIdInvalid,
    UserNotParticipant,
    ChatAdminRequired,
    ChannelPrivate,
    MessageDeleteForbidden,
    RPCError
)
from pyrogram.enums import ParseMode, ChatMemberStatus

# MongoDB Imports
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import DuplicateKeyError, ConnectionFailure

# Additional Utilities
import aiohttp
from collections import defaultdict


# ═══════════════════════════════════════════════════════════════
# SECTION 2: LOGGING CONFIGURATION
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('filestore_bot.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
# SECTION 3: ENVIRONMENT CONFIGURATION
# ═══════════════════════════════════════════════════════════════

class Config:
    """
    Bot Configuration - All credentials and settings
    """
    # Telegram Bot Configuration
    API_ID = int(os.environ.get("API_ID", "0"))
    API_HASH = os.environ.get("API_HASH", "")
    BOT_TOKEN = os.environ.get("BOT_TOKEN", "")

    # MongoDB Configuration
    MONGODB_URI = os.environ.get("MONGODB_URI", "mongodb://localhost:27017")
    DATABASE_NAME = os.environ.get("DATABASE_NAME", "filestore_bot")

    # Channel Configuration
    STORAGE_CHANNEL_ID = int(os.environ.get("STORAGE_CHANNEL_ID", "0"))  # Private channel for file storage
    FORCE_SUB_CHANNEL_ID = int(os.environ.get("FORCE_SUB_CHANNEL_ID", "0"))  # Public channel for force sub

    # Admin Configuration
    ADMIN_IDS = [int(x) for x in os.environ.get("ADMIN_IDS", "").split() if x.strip()]

    # Bot Configuration
    BOT_USERNAME = "@ruhivig85"
    BOT_NAME = "sᴍᴏᴏᴛʜ ʙᴇᴀᴛs ғɪʟᴇ sᴛᴏʀᴇ"

    # Link Configuration
    BASE_URL = os.environ.get("BASE_URL", "https://t.me/")  # Bot link base
    LINK_EXPIRY_DAYS = int(os.environ.get("LINK_EXPIRY_DAYS", "0"))  # 0 = permanent

    # Rate Limiting
    MAX_FILES_PER_BATCH = 50
    MAX_FILE_SIZE = 2000 * 1024 * 1024  # 2GB

    # Session Configuration
    BATCH_TIMEOUT = 300  # 5 minutes

    @classmethod
    def validate(cls):
        """Validate critical configuration"""
        errors = []
        if not cls.API_ID or cls.API_ID == 0:
            errors.append("API_ID is not set")
        if not cls.API_HASH:
            errors.append("API_HASH is not set")
        if not cls.BOT_TOKEN:
            errors.append("BOT_TOKEN is not set")
        if not cls.MONGODB_URI:
            errors.append("MONGODB_URI is not set")
        if not cls.STORAGE_CHANNEL_ID:
            errors.append("STORAGE_CHANNEL_ID is not set")
        if not cls.ADMIN_IDS:
            errors.append("ADMIN_IDS is not set")

        if errors:
            logger.error("Configuration Errors:\n" + "\n".join(errors))
            raise ValueError("Invalid configuration. Check environment variables.")

        logger.info("✅ Configuration validated successfully")


# ═══════════════════════════════════════════════════════════════
# SECTION 4: DATABASE ARCHITECTURE
# ═══════════════════════════════════════════════════════════════

class Database:
    """
    MongoDB Database Manager - Handles all database operations
    """

    def __init__(self):
        self.client: Optional[AsyncIOMotorClient] = None
        self.db = None
        self.users = None
        self.files = None
        self.batches = None
        self.banned_users = None
        self.stats = None

    async def connect(self):
        """Initialize MongoDB connection with retry logic"""
        max_retries = 5
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                logger.info(f"Connecting to MongoDB (Attempt {attempt + 1}/{max_retries})...")
                self.client = AsyncIOMotorClient(
                    Config.MONGODB_URI,
                    serverSelectionTimeoutMS=5000,
                    connectTimeoutMS=10000,
                    maxPoolSize=50
                )

                # Test connection
                await self.client.admin.command('ping')

                # Initialize database and collections
                self.db = self.client[Config.DATABASE_NAME]
                self.users = self.db.users
                self.files = self.db.files
                self.batches = self.db.batches
                self.banned_users = self.db.banned_users
                self.stats = self.db.stats

                # Create indexes for performance
                await self._create_indexes()

                logger.info("✅ MongoDB connected successfully")
                return

            except ConnectionFailure as e:
                logger.error(f"MongoDB connection failed: {e}")
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    await asyncio.sleep(retry_delay)
                else:
                    raise

    async def _create_indexes(self):
        """Create database indexes for optimal performance"""
        try:
            # Users collection indexes
            await self.users.create_index("user_id", unique=True)
            await self.users.create_index("username")
            await self.users.create_index("joined_date")

            # Files collection indexes
            await self.files.create_index("file_id", unique=True)
            await self.files.create_index("message_id")
            await self.files.create_index("user_id")
            await self.files.create_index("created_at")
            await self.files.create_index("link_code")

            # Batches collection indexes
            await self.batches.create_index("batch_id", unique=True)
            await self.batches.create_index("user_id")
            await self.batches.create_index("created_at")
            await self.batches.create_index("link_code", unique=True)

            # Banned users index
            await self.banned_users.create_index("user_id", unique=True)

            logger.info("✅ Database indexes created successfully")

        except Exception as e:
            logger.error(f"Error creating indexes: {e}")

    async def close(self):
        """Close MongoDB connection"""
        if self.client:
            self.client.close()
            logger.info("MongoDB connection closed")

    # ═══════════════════════════════════════════════════════════
    # USER MANAGEMENT
    # ═══════════════════════════════════════════════════════════

    async def add_user(self, user: User):
        """Add or update user in database"""
        try:
            user_data = {
                "user_id": user.id,
                "username": user.username,
                "first_name": user.first_name,
                "last_name": user.last_name,
                "joined_date": datetime.now(),
                "last_active": datetime.now(),
                "total_files": 0,
                "total_batches": 0,
                "is_premium": False
            }

            await self.users.update_one(
                {"user_id": user.id},
                {"$set": user_data, "$setOnInsert": {"joined_date": datetime.now()}},
                upsert=True
            )

        except Exception as e:
            logger.error(f"Error adding user {user.id}: {e}")

    async def get_user(self, user_id: int) -> Optional[Dict]:
        """Get user data from database"""
        try:
            return await self.users.find_one({"user_id": user_id})
        except Exception as e:
            logger.error(f"Error getting user {user_id}: {e}")
            return None

    async def update_user_activity(self, user_id: int):
        """Update user's last active timestamp"""
        try:
            await self.users.update_one(
                {"user_id": user_id},
                {"$set": {"last_active": datetime.now()}}
            )
        except Exception as e:
            logger.error(f"Error updating user activity {user_id}: {e}")

    async def get_all_users(self) -> List[Dict]:
        """Get all users from database"""
        try:
            cursor = self.users.find({})
            return await cursor.to_list(length=None)
        except Exception as e:
            logger.error(f"Error getting all users: {e}")
            return []

    async def get_users_count(self) -> int:
        """Get total number of users"""
        try:
            return await self.users.count_documents({})
        except Exception as e:
            logger.error(f"Error counting users: {e}")
            return 0

    # ═══════════════════════════════════════════════════════════
    # FILE MANAGEMENT
    # ═══════════════════════════════════════════════════════════

    async def save_file(self, user_id: int, message: Message, link_code: str) -> Optional[str]:
        """Save file information to database"""
        try:
            file_id = message.id

            # Extract file information
            file_data = {
                "file_id": f"{user_id}_{file_id}",
                "user_id": user_id,
                "message_id": message.id,
                "chat_id": Config.STORAGE_CHANNEL_ID,
                "link_code": link_code,
                "created_at": datetime.now(),
                "file_name": self._get_file_name(message),
                "file_size": self._get_file_size(message),
                "file_type": self._get_file_type(message),
                "mime_type": self._get_mime_type(message),
                "caption": message.caption if message.caption else "",
                "access_count": 0
            }

            await self.files.insert_one(file_data)

            # Update user stats
            await self.users.update_one(
                {"user_id": user_id},
                {"$inc": {"total_files": 1}}
            )

            return file_data["file_id"]

        except Exception as e:
            logger.error(f"Error saving file: {e}")
            return None

    async def get_file_by_code(self, link_code: str) -> Optional[Dict]:
        """Get file by link code"""
        try:
            return await self.files.find_one({"link_code": link_code})
        except Exception as e:
            logger.error(f"Error getting file by code {link_code}: {e}")
            return None

    async def delete_file(self, file_id: str) -> bool:
        """Delete file from database"""
        try:
            result = await self.files.delete_one({"file_id": file_id})
            return result.deleted_count > 0
        except Exception as e:
            logger.error(f"Error deleting file {file_id}: {e}")
            return False

    async def increment_file_access(self, file_id: str):
        """Increment file access counter"""
        try:
            await self.files.update_one(
                {"file_id": file_id},
                {"$inc": {"access_count": 1}}
            )
        except Exception as e:
            logger.error(f"Error incrementing access count: {e}")

    # ═══════════════════════════════════════════════════════════
    # BATCH MANAGEMENT
    # ═══════════════════════════════════════════════════════════

    async def create_batch(self, user_id: int, file_ids: List[str], link_code: str) -> Optional[str]:
        """Create a batch of files"""
        try:
            batch_id = f"batch_{user_id}_{int(time.time())}"

            batch_data = {
                "batch_id": batch_id,
                "user_id": user_id,
                "link_code": link_code,
                "file_ids": file_ids,
                "created_at": datetime.now(),
                "total_files": len(file_ids),
                "access_count": 0,
                "is_active": True
            }

            await self.batches.insert_one(batch_data)

            # Update user stats
            await self.users.update_one(
                {"user_id": user_id},
                {"$inc": {"total_batches": 1}}
            )

            return batch_id

        except Exception as e:
            logger.error(f"Error creating batch: {e}")
            return None

    async def get_batch_by_code(self, link_code: str) -> Optional[Dict]:
        """Get batch by link code"""
        try:
            return await self.batches.find_one({"link_code": link_code})
        except Exception as e:
            logger.error(f"Error getting batch by code {link_code}: {e}")
            return None

    async def update_batch(self, batch_id: str, file_ids: List[str]) -> bool:
        """Update batch file list"""
        try:
            result = await self.batches.update_one(
                {"batch_id": batch_id},
                {"$set": {"file_ids": file_ids, "total_files": len(file_ids)}}
            )
            return result.modified_count > 0
        except Exception as e:
            logger.error(f"Error updating batch {batch_id}: {e}")
            return False

    async def delete_batch(self, batch_id: str) -> bool:
        """Delete batch from database"""
        try:
            result = await self.batches.delete_one({"batch_id": batch_id})
            return result.deleted_count > 0
        except Exception as e:
            logger.error(f"Error deleting batch {batch_id}: {e}")
            return False

    async def increment_batch_access(self, batch_id: str):
        """Increment batch access counter"""
        try:
            await self.batches.update_one(
                {"batch_id": batch_id},
                {"$inc": {"access_count": 1}}
            )
        except Exception as e:
            logger.error(f"Error incrementing batch access count: {e}")

    # ═══════════════════════════════════════════════════════════
    # BAN MANAGEMENT
    # ═══════════════════════════════════════════════════════════

    async def ban_user(self, user_id: int, reason: str = "No reason provided"):
        """Ban a user"""
        try:
            ban_data = {
                "user_id": user_id,
                "banned_at": datetime.now(),
                "reason": reason
            }
            await self.banned_users.update_one(
                {"user_id": user_id},
                {"$set": ban_data},
                upsert=True
            )
            logger.info(f"User {user_id} banned: {reason}")
        except Exception as e:
            logger.error(f"Error banning user {user_id}: {e}")

    async def unban_user(self, user_id: int) -> bool:
        """Unban a user"""
        try:
            result = await self.banned_users.delete_one({"user_id": user_id})
            if result.deleted_count > 0:
                logger.info(f"User {user_id} unbanned")
                return True
            return False
        except Exception as e:
            logger.error(f"Error unbanning user {user_id}: {e}")
            return False

    async def is_user_banned(self, user_id: int) -> bool:
        """Check if user is banned"""
        try:
            result = await self.banned_users.find_one({"user_id": user_id})
            return result is not None
        except Exception as e:
            logger.error(f"Error checking ban status {user_id}: {e}")
            return False

    # ═══════════════════════════════════════════════════════════
    # STATISTICS
    # ═══════════════════════════════════════════════════════════

    async def get_stats(self) -> Dict:
        """Get comprehensive bot statistics"""
        try:
            total_users = await self.users.count_documents({})
            total_files = await self.files.count_documents({})
            total_batches = await self.batches.count_documents({})
            total_banned = await self.banned_users.count_documents({})

            # Get today's stats
            today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
            new_users_today = await self.users.count_documents({"joined_date": {"$gte": today_start}})
            new_files_today = await self.files.count_documents({"created_at": {"$gte": today_start}})

            return {
                "total_users": total_users,
                "total_files": total_files,
                "total_batches": total_batches,
                "total_banned": total_banned,
                "new_users_today": new_users_today,
                "new_files_today": new_files_today,
                "timestamp": datetime.now()
            }

        except Exception as e:
            logger.error(f"Error getting stats: {e}")
            return {}

    # ═══════════════════════════════════════════════════════════
    # HELPER METHODS
    # ═══════════════════════════════════════════════════════════

    def _get_file_name(self, message: Message) -> str:
        """Extract file name from message"""
        if message.document:
            return message.document.file_name or "document"
        elif message.video:
            return message.video.file_name or "video.mp4"
        elif message.audio:
            return message.audio.file_name or "audio.mp3"
        elif message.photo:
            return "photo.jpg"
        elif message.voice:
            return "voice.ogg"
        elif message.video_note:
            return "video_note.mp4"
        return "file"

    def _get_file_size(self, message: Message) -> int:
        """Extract file size from message"""
        if message.document:
            return message.document.file_size or 0
        elif message.video:
            return message.video.file_size or 0
        elif message.audio:
            return message.audio.file_size or 0
        elif message.photo:
            return message.photo.file_size or 0
        elif message.voice:
            return message.voice.file_size or 0
        return 0

    def _get_file_type(self, message: Message) -> str:
        """Get file type from message"""
        if message.document:
            return "document"
        elif message.video:
            return "video"
        elif message.audio:
            return "audio"
        elif message.photo:
            return "photo"
        elif message.voice:
            return "voice"
        elif message.video_note:
            return "video_note"
        return "unknown"

    def _get_mime_type(self, message: Message) -> str:
        """Get MIME type from message"""
        if message.document:
            return message.document.mime_type or "application/octet-stream"
        elif message.video:
            return message.video.mime_type or "video/mp4"
        elif message.audio:
            return message.audio.mime_type or "audio/mpeg"
        return "application/octet-stream"


# ═══════════════════════════════════════════════════════════════
# SECTION 5: LINK ENCODER/DECODER
# ═══════════════════════════════════════════════════════════════

class LinkGenerator:
    """
    Advanced link encoding and decoding system
    """

    @staticmethod
    def encode(data: str) -> str:
        """
        Encode data to base64 with custom salt
        """
        try:
            # Add timestamp and salt for uniqueness
            salt = hashlib.md5(str(time.time()).encode()).hexdigest()[:8]
            encoded_data = f"{data}:{salt}"

            # Base64 encode
            encoded_bytes = base64.urlsafe_b64encode(encoded_data.encode())
            encoded_str = encoded_bytes.decode().rstrip('=')

            return encoded_str

        except Exception as e:
            logger.error(f"Error encoding data: {e}")
            return ""

    @staticmethod
    def decode(encoded: str) -> Optional[str]:
        """
        Decode base64 encoded data
        """
        try:
            # Add padding if needed
            padding = 4 - (len(encoded) % 4)
            if padding != 4:
                encoded += '=' * padding

            # Base64 decode
            decoded_bytes = base64.urlsafe_b64decode(encoded.encode())
            decoded_str = decoded_bytes.decode()

            # Remove salt
            data = decoded_str.split(':')[0]

            return data

        except Exception as e:
            logger.error(f"Error decoding data: {e}")
            return None

    @staticmethod
    def generate_file_code(file_id: str) -> str:
        """Generate unique code for single file"""
        return LinkGenerator.encode(f"F_{file_id}")

    @staticmethod
    def generate_batch_code(batch_id: str) -> str:
        """Generate unique code for batch"""
        return LinkGenerator.encode(f"B_{batch_id}")

    @staticmethod
    def parse_code(code: str) -> Optional[Dict]:
        """Parse encoded code and return type and ID"""
        decoded = LinkGenerator.decode(code)
        if not decoded:
            return None

        parts = decoded.split('_', 1)
        if len(parts) != 2:
            return None

        code_type, item_id = parts

        if code_type == 'F':
            return {"type": "file", "id": item_id}
        elif code_type == 'B':
            return {"type": "batch", "id": item_id}

        return None


# Initialize global database instance
db = Database()


# ═══════════════════════════════════════════════════════════════
# SECTION 6: SESSION MANAGER
# ═══════════════════════════════════════════════════════════════

class SessionManager:
    """
    Manage user sessions for batch operations and temporary states
    """

    def __init__(self):
        self.sessions: Dict[int, Dict] = {}
        self.batch_files: Dict[int, List[Message]] = defaultdict(list)

    def create_batch_session(self, user_id: int):
        """Create a new batch session for user"""
        self.sessions[user_id] = {
            "mode": "batch",
            "created_at": time.time(),
            "files": []
        }
        self.batch_files[user_id] = []
        logger.info(f"Batch session created for user {user_id}")

    def add_file_to_batch(self, user_id: int, message: Message):
        """Add file to user's batch session"""
        if user_id in self.sessions and self.sessions[user_id]["mode"] == "batch":
            self.batch_files[user_id].append(message)
            self.sessions[user_id]["files"].append(message.id)

    def get_batch_files(self, user_id: int) -> List[Message]:
        """Get all files in user's batch session"""
        return self.batch_files.get(user_id, [])

    def clear_batch_session(self, user_id: int):
        """Clear user's batch session"""
        if user_id in self.sessions:
            del self.sessions[user_id]
        if user_id in self.batch_files:
            del self.batch_files[user_id]
        logger.info(f"Batch session cleared for user {user_id}")

    def is_in_batch_mode(self, user_id: int) -> bool:
        """Check if user is in batch mode"""
        return user_id in self.sessions and self.sessions[user_id]["mode"] == "batch"

    def check_session_timeout(self):
        """Check and clear expired sessions"""
        current_time = time.time()
        expired_users = []

        for user_id, session in self.sessions.items():
            if current_time - session["created_at"] > Config.BATCH_TIMEOUT:
                expired_users.append(user_id)

        for user_id in expired_users:
            self.clear_batch_session(user_id)
            logger.info(f"Session timeout for user {user_id}")

    def create_edit_session(self, user_id: int, link_code: str):
        """Create link edit session"""
        self.sessions[user_id] = {
            "mode": "edit",
            "link_code": link_code,
            "created_at": time.time()
        }

    def get_edit_session(self, user_id: int) -> Optional[Dict]:
        """Get user's edit session"""
        session = self.sessions.get(user_id)
        if session and session["mode"] == "edit":
            return session
        return None


# Initialize session manager
session_manager = SessionManager()


# ═══════════════════════════════════════════════════════════════
# END OF SECTION 1-6
# ═══════════════════════════════════════════════════════════════

# Type 'CONTINUE' to proceed with:
# - Core File Handling & Link Generation
# - Force Subscribe System
# - UI/UX Components
# - Message Handlers
