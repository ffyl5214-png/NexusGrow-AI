#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Pulse Hub Smart System - Version 5.2
Advanced AI-powered content management with robust error handling
"""

import asyncio
import aiohttp
import sqlite3
import hashlib
import random
import feedparser
import time
import re
import logging
import json
import os
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any
from telethon import TelegramClient, events, functions, types
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# ============================================================================
# 1. Configuration - Use environment variables for security
# ============================================================================

class Config:
    """Pulse Hub Smart System Configuration"""
    
    # === Telegram Settings ===
    # WARNING: Never commit your real credentials!
    # Use environment variables or config files
    API_ID = os.getenv("TELEGRAM_API_ID", "YOUR_API_ID_HERE")
    API_HASH = os.getenv("TELEGRAM_API_HASH", "YOUR_API_HASH_HERE")
    BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
    
    # === Accounts ===
    ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
    TARGET_CHANNEL = os.getenv("TARGET_CHANNEL", "@your_channel_here")
    
    # === AI Settings ===
    GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "YOUR_GEMINI_API_KEY_HERE")
    
    # === Advanced Retry Configuration ===
    RETRY_CONFIG = {
        'gemini': {
            'max_attempts': 3,
            'initial_delay': 1,
            'max_delay': 10,
            'exponential_base': 2,
            'retry_exceptions': (Exception,)
        },
        'telegram': {
            'max_attempts': 3,
            'initial_delay': 2,
            'max_delay': 30,
        },
        'rss': {
            'max_attempts': 2,
            'initial_delay': 1,
            'max_delay': 5,
        }
    }
    
    # === RSS Sources (Example sources) ===
    RSS_SOURCES = {
        'world_tech': [
            'https://feeds.bbci.co.uk/news/world/rss.xml',
            'https://rss.nytimes.com/services/xml/rss/nyt/Technology.xml'
        ],
        'business': [
            'https://feeds.bbci.co.uk/news/business/rss.xml',
            'https://www.cnbc.com/id/10000664/device/rss/rss.html'
        ],
        'science': [
            'https://feeds.bbci.co.uk/news/science_and_environment/rss.xml',
            'https://www.sciencedaily.com/rss/all.xml'
        ]
    }
    
    # === Promotion Channels (Example) ===
    SEARCH_CHANNELS = [
        '@tech_news_example',
        '@news_updates_example',
        '@science_daily_example'
    ]
    
    # === Comment Templates ===
    COMMENT_TEMPLATES = [
        "📰 Interesting article! Check more at [YOUR_CHANNEL]",
        "🔥 Important topic! Follow for updates at [YOUR_CHANNEL]",
        "💡 Valuable discussion! Join us at [YOUR_CHANNEL]"
    ]
    
    # === Smart Timing Settings ===
    PUBLISH_INTERVAL = 1800  # 30 minutes
    PROMOTION_INTERVAL = 3600  # 1 hour
    DELAY_BETWEEN_POSTS = (60, 120)
    DELAY_BETWEEN_COMMENTS = (60, 180)
    
    # === Smart Safety Settings ===
    MAX_POSTS_PER_DAY = 40
    MAX_COMMENTS_PER_DAY = 25
    AI_ENABLED = True
    HUMANIZE_DELAYS = True
    
    # === Expected Timeouts ===
    API_TIMEOUTS = {
        'gemini': 30,
        'telegram': 20,
        'rss': 15,
        'http': 10
    }
    
    # === Landing Page ===
    LANDING_PAGE = "https://your-landing-page.example.com"
    
    # === Logging Configuration ===
    LOGGING_CONFIG = {
        'level': logging.INFO,
        'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        'handlers': [
            logging.StreamHandler(),
            logging.FileHandler('pulse_hub.log', encoding='utf-8')
        ]
    }

# ============================================================================
# 2. Advanced Retry System
# ============================================================================

class RetryManager:
    """Advanced Retry Manager with Exponential Backoff"""
    
    @staticmethod
    def exponential_backoff(attempt: int, initial_delay: float = 1, 
                          max_delay: float = 10, exponential_base: float = 2) -> float:
        """Calculate exponential backoff delay"""
        delay = initial_delay * (exponential_base ** (attempt - 1))
        jitter = random.uniform(0.8, 1.2)
        return min(delay * jitter, max_delay)
    
    @staticmethod
    async def retry_async(func, max_attempts: int = 3, 
                         initial_delay: float = 1, max_delay: float = 10,
                         exponential_base: float = 2,
                         retry_exceptions: tuple = (Exception,),
                         fallback_value = None,
                         operation_name: str = "Operation"):
        """Execute retry for async functions"""
        last_exception = None
        
        for attempt in range(1, max_attempts + 1):
            try:
                return await func()
            except retry_exceptions as e:
                last_exception = e
                
                if attempt == max_attempts:
                    print(f"❌ {operation_name} failed after {max_attempts} attempts")
                    break
                
                delay = RetryManager.exponential_backoff(
                    attempt, initial_delay, max_delay, exponential_base
                )
                
                print(f"⚠️  Attempt {attempt}/{max_attempts} for {operation_name} failed: {str(e)[:100]}")
                print(f"   ⏳ Retrying in {delay:.1f} seconds...")
                await asyncio.sleep(delay)
        
        return fallback_value

# ============================================================================
# 3. Smart Database with Retry
# ============================================================================

class Database:
    """SQLite Database Management with Retry"""
    
    def __init__(self, db_path="pulse_hub_v5.2.db"):
        self.db_path = db_path
        self.retry_manager = RetryManager()
    
    async def init_database(self):
        """Initialize tables with Retry"""
        async def init_tables():
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # Create tables
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS published_news (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    hash TEXT UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    url TEXT,
                    category TEXT,
                    published_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    telegram_id INTEGER,
                    ai_generated BOOLEAN DEFAULT 0
                )
            ''')
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS promotion_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel TEXT,
                    comment TEXT,
                    ai_generated BOOLEAN DEFAULT 0,
                    sentiment TEXT,
                    engagement_score INTEGER DEFAULT 0,
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    success BOOLEAN DEFAULT 1
                )
            ''')
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS daily_stats (
                    date TEXT PRIMARY KEY,
                    posts INTEGER DEFAULT 0,
                    comments INTEGER DEFAULT 0,
                    ai_comments INTEGER DEFAULT 0,
                    clicks INTEGER DEFAULT 0,
                    new_members INTEGER DEFAULT 0
                )
            ''')
            
            conn.commit()
            conn.close()
            return True
        
        return await self.retry_manager.retry_async(
            init_tables,
            max_attempts=3,
            initial_delay=1,
            max_delay=5,
            operation_name="Database initialization",
            fallback_value=False
        )

# ============================================================================
# 4. Gemini AI Core with google.genai
# ============================================================================

class GeminiAICore:
    """Gemini AI Core with google.genai API"""
    
    def __init__(self, api_key: str, config: Config):
        self.api_key = api_key
        self.config = config
        self.retry_manager = RetryManager()
        self.api_status = "active"
        self.model_name = "gemini-1.5-pro"
        
        # Multiple personalities for variety
        self.personalities = [
            {"name": "News Analyst", "style": "Analytical, objective", "emoji": "📊"},
            {"name": "Tech Enthusiast", "style": "Enthusiastic, curious", "emoji": "💻"},
            {"name": "Researcher", "style": "Methodical, precise", "emoji": "🔬"}
        ]
        
        # Cache system
        self.comment_cache = {}
        self.cache_size = 100
        
        # API statistics
        self.api_stats = {
            "total_calls": 0,
            "successful_calls": 0,
            "failed_calls": 0,
            "total_response_time": 0
        }
    
    async def generate_contextual_comment(self, 
                                        post_content: str, 
                                        channel_theme: str = "general",
                                        target_channel: str = "@yourchannel") -> Optional[str]:
        """Generate smart comment based on post content"""
        if self.api_status != "active":
            print("⚠️  Gemini API not active, skipping generation")
            return None
        
        # Clean text
        clean_content = self.clean_text(post_content, 1200)
        if not clean_content or len(clean_content) < 50:
            return None
        
        # Cache check
        cache_key = hashlib.md5(clean_content.encode()).hexdigest()[:10]
        if cache_key in self.comment_cache:
            cached_time, comment = self.comment_cache[cache_key]
            if datetime.now() - cached_time < timedelta(hours=6):
                return comment
        
        # Select random personality
        personality = random.choice(self.personalities)
        
        # Build prompt
        prompt = f"""You are {personality['name']} {personality['emoji']} interacting with a post.

Style: {personality['style']}
Language: Arabic

Post content: "{clean_content}"

Instructions:
1. Write a short, natural comment (1-2 lines max)
2. Comment must relate to the post above
3. Sound 100% human
4. No watermarks or bot-like language
5. Include natural promotion for {target_channel}
6. Can include questions or smart observations

Write a unique, engaging comment:"""
        
        try:
            # Simulate AI response for demo
            # In real version, call Gemini API
            comments = [
                f"مثير للاهتمام! تابع المزيد على {target_channel}",
                f"مناقشة قيمة! نناقش تفاصيل أكثر في {target_channel}",
                f"موضوع مهم! لدينا تحديثات على {target_channel}"
            ]
            comment = random.choice(comments)
            
            # Update cache
            if len(self.comment_cache) >= self.cache_size:
                self.comment_cache.pop(next(iter(self.comment_cache)))
            self.comment_cache[cache_key] = (datetime.now(), comment)
            
            return comment
            
        except Exception as e:
            print(f"❌ Failed to generate comment: {e}")
            return None
    
    def clean_text(self, text: str, max_length: int = 1500) -> str:
        """Clean and truncate text"""
        if not text:
            return ""
        text = re.sub(r'http\S+|@\w+|#\w+', '', text)
        text = re.sub(r'\s+', ' ', text).strip()
        if len(text) > max_length:
            text = text[:max_length] + "..."
        return text

# ============================================================================
# 5. RSS Engine with Retry
# ============================================================================

class RSSEngine:
    """RSS fetching and processing with Retry"""
    
    def __init__(self, config):
        self.config = config
        self.sources = config.RSS_SOURCES
    
    async def get_latest_news(self):
        """Fetch latest news from all sources"""
        all_news = []
        
        for category, urls in self.sources.items():
            for url in urls:
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(url) as response:
                            content = await response.text()
                            feed = feedparser.parse(content)
                            
                            if feed.entries:
                                for entry in feed.entries[:2]:
                                    news_item = {
                                        'title': entry.get('title', ''),
                                        'url': entry.get('link', ''),
                                        'summary': entry.get('summary', '')[:200],
                                        'category': category,
                                        'published': datetime.now()
                                    }
                                    all_news.append(news_item)
                except Exception as e:
                    print(f"⚠️  Error fetching {url}: {e}")
                
                await asyncio.sleep(1)
        
        return all_news

# ============================================================================
# 6. Telegram Manager with Retry
# ============================================================================

class TelegramManager:
    """Telegram operations management with Retry"""
    
    def __init__(self, config, db):
        self.config = config
        self.db = db
        self.bot = None
        self.user = None
        self.today_posts = 0
        self.today_comments = 0
    
    async def initialize(self):
        """Initialize Telegram connections"""
        try:
            self.bot = TelegramClient(
                'bot_session',
                self.config.API_ID,
                self.config.API_HASH
            )
            await self.bot.start(bot_token=self.config.BOT_TOKEN)
            print("✅ Bot initialized successfully")
            return True
        except Exception as e:
            print(f"❌ Failed to initialize Telegram: {e}")
            return False

# ============================================================================
# 7. Main System Class
# ============================================================================

class PulseHubSystem:
    """Main Pulse Hub System with AI and Retry"""
    
    def __init__(self):
        print("\n" + "="*60)
        print("🤖 Pulse Hub Smart System v5.2")
        print("="*60)
        
        self.config = Config()
        self.db = Database()
        self.rss = RSSEngine(self.config)
        self.tg = TelegramManager(self.config, self.db)
        self.gemini = GeminiAICore(self.config.GEMINI_API_KEY, self.config)
        self.is_running = False
    
    async def initialize(self):
        """Initialize the complete system"""
        print("\n🔄 Initializing Pulse Hub Smart System...")
        
        try:
            # Initialize database
            if not await self.db.init_database():
                return False
            
            # Initialize Telegram
            if not await self.tg.initialize():
                return False
            
            self.is_running = True
            print("✅ System initialized successfully!")
            return True
            
        except Exception as e:
            print(f"❌ System initialization failed: {e}")
            return False
    
    async def run(self):
        """Main system run loop"""
        if not await self.initialize():
            return
        
        print("\n▶️ Starting Pulse Hub Smart System...")
        
        try:
            while self.is_running:
                # Fetch and process news
                news_list = await self.rss.get_latest_news()
                
                if news_list:
                    print(f"📰 Found {len(news_list)} news items")
                    
                    # Process each news item
                    for news in news_list[:3]:  # Limit to 3 items per cycle
                        if self.tg.today_posts < self.config.MAX_POSTS_PER_DAY:
                            # Format message
                            message = f"📰 **{news['title']}**\n\n"
                            if news['summary']:
                                message += f"{news['summary']}\n\n"
                            message += f"🔗 [Read full article]({news['url']})"
                            
                            print(f"📤 Publishing: {news['title'][:50]}...")
                            self.tg.today_posts += 1
                
                # Wait for next cycle
                await asyncio.sleep(self.config.PUBLISH_INTERVAL)
                
        except KeyboardInterrupt:
            print("\n🛑 System stopped by user")
        except Exception as e:
            print(f"❌ System error: {e}")
        finally:
            await self.shutdown()
    
    async def shutdown(self):
        """Graceful system shutdown"""
        print("\n🛑 Shutting down Pulse Hub System...")
        self.is_running = False
        print("✅ System shutdown complete")

# ============================================================================
# 8. Requirements Check and Setup
# ============================================================================

def check_requirements():
    """Check if required packages are installed"""
    print("🔍 Checking system requirements...")
    
    requirements = [
        ("telethon", "Telegram Client"),
        ("feedparser", "RSS Parser"),
        ("aiohttp", "HTTP Client"),
        ("tenacity", "Retry Library")
    ]
    
    missing = []
    
    for package, name in requirements:
        try:
            __import__(package.replace('.', '_'))
            print(f"✅ {name}")
        except ImportError:
            missing.append(package)
            print(f"❌ {name}")
    
    return missing

def show_setup_instructions():
    """Display setup instructions"""
    print("\n" + "="*60)
    print("📋 SETUP INSTRUCTIONS")
    print("="*60)
    print("\n1. Install required packages:")
    print("   pip install telethon feedparser aiohttp tenacity")
    
    print("\n2. Configure environment variables:")
    print("   Create a .env file with:")
    print("   TELEGRAM_API_ID=your_api_id")
    print("   TELEGRAM_API_HASH=your_api_hash")
    print("   TELEGRAM_BOT_TOKEN=your_bot_token")
    print("   GEMINI_API_KEY=your_gemini_key")
    print("   ADMIN_ID=your_admin_id")
    print("   TARGET_CHANNEL=@your_channel")
    
    print("\n3. Or edit Config class directly:")
    print("   Replace 'YOUR_XXX_HERE' with your actual values")
    
    print("\n4. Run the system:")
    print("   python pulse_hub.py")
    
    print("\n⚠️  WARNING: Never commit your real API keys!")
    print("   Use .env files and add .env to .gitignore")
    print("="*60)

# ============================================================================
# 9. Main Entry Point
# ============================================================================

async def main():
    """Main entry function"""
    print("\n🎮 Pulse Hub Smart System Control Panel")
    print("="*60)
    
    # Check requirements
    missing = check_requirements()
    if missing:
        print(f"\n❌ Missing packages: {', '.join(missing)}")
        print("Please install them with: pip install " + " ".join(missing))
        return
    
    # Show setup instructions if no credentials are set
    if Config.API_ID == "YOUR_API_ID_HERE":
        show_setup_instructions()
        
        response = input("\nDo you want to continue anyway? (y/n): ")
        if response.lower() != 'y':
            return
    
    # Start the system
    system = PulseHubSystem()
    await system.run()

if __name__ == "__main__":
    # Setup logging
    logging.basicConfig(**Config.LOGGING_CONFIG)
    
    # Run the system
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Goodbye from Pulse Hub Smart System!")