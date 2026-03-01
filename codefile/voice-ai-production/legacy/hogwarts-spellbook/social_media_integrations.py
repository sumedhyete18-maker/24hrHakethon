"""
╔══════════════════════════════════════════════════════════════╗
║  🌐 SOCIAL MEDIA INTEGRATIONS FOR HOGWARTS VOICE SPELLBOOK  ║
║  WhatsApp, Telegram, Facebook, Instagram, Twitter, LinkedIn  ║
╚══════════════════════════════════════════════════════════════╝
"""

import os, json, requests, base64, logging
from datetime import datetime
from typing import Dict, List, Optional, Any
from dataclasses import dataclass
from pathlib import Path

log = logging.getLogger(__name__)

@dataclass
class SocialMessage:
    """Universal message format for all platforms"""
    platform: str
    recipient_id: str
    content: str
    message_type: str = "text"  # text, audio, image, video
    media_url: Optional[str] = None
    translation: Optional[str] = None
    voice_note: Optional[bytes] = None

class SocialMediaManager:
    """Unified manager for all social media platforms"""
    
    def __init__(self, config_file: str = "social_config.json"):
        self.config_file = Path(config_file)
        self.config = self._load_config()
        self.platforms = {}
        self._init_platforms()
    
    def _load_config(self) -> Dict:
        """Load social media API configuration"""
        if self.config_file.exists():
            return json.loads(self.config_file.read_text())
        return self._create_default_config()
    
    def _create_default_config(self) -> Dict:
        """Create default configuration template"""
        default_config = {
            "whatsapp": {
                "enabled": False,
                "api_key": "your-whatsapp-api-key",
                "phone_number_id": "your-phone-number-id",
                "webhook_verify_token": "your-verify-token",
                "base_url": "https://graph.facebook.com/v18.0"
            },
            "telegram": {
                "enabled": False,
                "bot_token": "your-telegram-bot-token",
                "base_url": "https://api.telegram.org/bot"
            },
            "twitter": {
                "enabled": False,
                "api_key": "your-twitter-api-key",
                "api_secret": "your-twitter-api-secret",
                "access_token": "your-access-token",
                "access_token_secret": "your-access-token-secret",
                "base_url": "https://api.twitter.com/2"
            },
            "facebook": {
                "enabled": False,
                "page_access_token": "your-page-access-token",
                "page_id": "your-page-id",
                "base_url": "https://graph.facebook.com/v18.0"
            },
            "instagram": {
                "enabled": False,
                "access_token": "your-instagram-access-token",
                "business_account_id": "your-business-account-id",
                "base_url": "https://graph.facebook.com/v18.0"
            },
            "linkedin": {
                "enabled": False,
                "access_token": "your-linkedin-access-token",
                "person_id": "your-person-id",
                "base_url": "https://api.linkedin.com/v2"
            }
        }
        
        # Save default config
        self.config_file.write_text(json.dumps(default_config, indent=2))
        log.info(f"Created default config template: {self.config_file}")
        return default_config
    
    def _init_platforms(self):
        """Initialize enabled platform connectors"""
        if self.config["whatsapp"]["enabled"]:
            self.platforms["whatsapp"] = WhatsAppConnector(self.config["whatsapp"])
        
        if self.config["telegram"]["enabled"]:
            self.platforms["telegram"] = TelegramConnector(self.config["telegram"])
        
        if self.config["twitter"]["enabled"]:
            self.platforms["twitter"] = TwitterConnector(self.config["twitter"])
        
        if self.config["facebook"]["enabled"]:
            self.platforms["facebook"] = FacebookConnector(self.config["facebook"])
        
        if self.config["instagram"]["enabled"]:
            self.platforms["instagram"] = InstagramConnector(self.config["instagram"])
        
        if self.config["linkedin"]["enabled"]:
            self.platforms["linkedin"] = LinkedInConnector(self.config["linkedin"])
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send message through specified platform"""
        if message.platform not in self.platforms:
            return {"success": False, "error": f"Platform {message.platform} not enabled"}
        
        connector = self.platforms[message.platform]
        return connector.send_message(message)
    
    def get_supported_platforms(self) -> List[str]:
        """Get list of supported and enabled platforms"""
        return list(self.platforms.keys())
    
    def enable_platform(self, platform: str, api_credentials: Dict[str, str]):
        """Enable a platform with API credentials"""
        if platform in self.config:
            self.config[platform].update(api_credentials)
            self.config[platform]["enabled"] = True
            self._save_config()
            self._init_platforms()
            return {"success": True, "message": f"{platform} enabled"}
        return {"success": False, "error": f"Platform {platform} not supported"}

class WhatsAppConnector:
    """WhatsApp Business API connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = config["base_url"]
        self.headers = {
            "Authorization": f"Bearer {config['api_key']}",
            "Content-Type": "application/json"
        }
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send WhatsApp message"""
        try:
            url = f"{self.base_url}/{self.config['phone_number_id']}/messages"
            
            payload = {
                "messaging_product": "whatsapp",
                "to": message.recipient_id,
                "type": "text" if message.message_type == "text" else "audio"
            }
            
            if message.message_type == "text":
                content = message.translation if message.translation else message.content
                payload["text"] = {"body": content}
            elif message.message_type == "audio" and message.voice_note:
                # Handle audio file upload
                payload["audio"] = {"link": message.media_url}
            
            response = requests.post(url, json=payload, headers=self.headers)
            
            if response.status_code == 200:
                return {"success": True, "message_id": response.json().get("messages", [{}])[0].get("id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"WhatsApp send error: {e}")
            return {"success": False, "error": str(e)}

class TelegramConnector:
    """Telegram Bot API connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = f"{config['base_url']}{config['bot_token']}"
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send Telegram message"""
        try:
            url = f"{self.base_url}/sendMessage"
            
            content = message.translation if message.translation else message.content
            payload = {
                "chat_id": message.recipient_id,
                "text": content,
                "parse_mode": "HTML"
            }
            
            response = requests.post(url, json=payload)
            
            if response.status_code == 200:
                return {"success": True, "message_id": response.json().get("result", {}).get("message_id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"Telegram send error: {e}")
            return {"success": False, "error": str(e)}

class TwitterConnector:
    """Twitter API v2 connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = config["base_url"]
        self.headers = {
            "Authorization": f"Bearer {config['api_key']}",
            "Content-Type": "application/json"
        }
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send Tweet (Twitter doesn't support direct messaging to arbitrary users)"""
        try:
            url = f"{self.base_url}/tweets"
            
            content = message.translation if message.translation else message.content
            payload = {"text": content[:280]}  # Twitter character limit
            
            response = requests.post(url, json=payload, headers=self.headers)
            
            if response.status_code == 201:
                return {"success": True, "tweet_id": response.json().get("data", {}).get("id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"Twitter send error: {e}")
            return {"success": False, "error": str(e)}

class FacebookConnector:
    """Facebook Page API connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = config["base_url"]
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send Facebook message"""
        try:
            url = f"{self.base_url}/me/messages"
            
            params = {"access_token": self.config["page_access_token"]}
            content = message.translation if message.translation else message.content
            
            payload = {
                "recipient": {"id": message.recipient_id},
                "message": {"text": content}
            }
            
            response = requests.post(url, json=payload, params=params)
            
            if response.status_code == 200:
                return {"success": True, "message_id": response.json().get("message_id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"Facebook send error: {e}")
            return {"success": False, "error": str(e)}

class InstagramConnector:
    """Instagram Business API connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = config["base_url"]
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send Instagram DM (limited functionality)"""
        try:
            # Instagram has limited DM API access
            url = f"{self.base_url}/{self.config['business_account_id']}/messages"
            
            params = {"access_token": self.config["access_token"]}
            content = message.translation if message.translation else message.content
            
            payload = {
                "recipient": {"id": message.recipient_id},
                "message": {"text": content}
            }
            
            response = requests.post(url, json=payload, params=params)
            
            if response.status_code == 200:
                return {"success": True, "message_id": response.json().get("messages", [{}])[0].get("id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"Instagram send error: {e}")
            return {"success": False, "error": str(e)}

class LinkedInConnector:
    """LinkedIn API v2 connector"""
    
    def __init__(self, config: Dict):
        self.config = config
        self.base_url = config["base_url"]
        self.headers = {
            "Authorization": f"Bearer {config['access_token']}",
            "Content-Type": "application/json"
        }
    
    def send_message(self, message: SocialMessage) -> Dict[str, Any]:
        """Send LinkedIn message"""
        try:
            url = f"{self.base_url}/messageConversations"
            
            content = message.translation if message.translation else message.content
            
            payload = {
                "recipients": [{"person": message.recipient_id}],
                "message": {"body": content}
            }
            
            response = requests.post(url, json=payload, headers=self.headers)
            
            if response.status_code == 201:
                return {"success": True, "conversation_id": response.json().get("id")}
            else:
                return {"success": False, "error": response.text}
                
        except Exception as e:
            log.error(f"LinkedIn send error: {e}")
            return {"success": False, "error": str(e)}
