"""
╔══════════════════════════════════════════════════════════════╗
║  🌐 SOCIAL MEDIA FLASK ROUTES FOR HOGWARTS VOICE SPELLBOOK   ║
║  RESTful endpoints for social media messaging integration    ║
╚══════════════════════════════════════════════════════════════╝
"""

from flask import request, jsonify
from social_media_integrations import SocialMediaManager, SocialMessage
import logging

log = logging.getLogger(__name__)

# Initialize social media manager
social_manager = SocialMediaManager()

def init_social_routes(app):
    """Initialize all social media routes"""
    
    @app.route("/api/social/platforms", methods=["GET"])
    def get_supported_platforms():
        """Get list of supported and enabled platforms"""
        try:
            platforms = social_manager.get_supported_platforms()
            all_platforms = list(social_manager.config.keys())
            
            return jsonify({
                "success": True,
                "enabled_platforms": platforms,
                "all_platforms": all_platforms,
                "config_status": {k: v.get("enabled", False) for k, v in social_manager.config.items()}
            })
        except Exception as e:
            log.error(f"Error getting platforms: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/config", methods=["GET"])
    def get_social_config():
        """Get current social media configuration (without sensitive data)"""
        try:
            safe_config = {}
            for platform, config in social_manager.config.items():
                safe_config[platform] = {
                    "enabled": config.get("enabled", False),
                    "configured": bool(config.get("api_key") or config.get("bot_token") or 
                                     config.get("access_token") or config.get("page_access_token"))
                }
            
            return jsonify({
                "success": True,
                "config": safe_config
            })
        except Exception as e:
            log.error(f"Error getting config: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/config/<platform>", methods=["POST"])
    def configure_platform(platform):
        """Configure a social media platform"""
        try:
            data = request.get_json()
            
            if not data:
                return jsonify({"success": False, "error": "No configuration data provided"}), 400
            
            result = social_manager.enable_platform(platform, data)
            
            if result["success"]:
                return jsonify(result)
            else:
                return jsonify(result), 400
                
        except Exception as e:
            log.error(f"Error configuring {platform}: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/send", methods=["POST"])
    def send_social_message():
        """Send message to social media platform"""
        try:
            data = request.get_json()
            
            required_fields = ["platform", "recipient_id", "content"]
            for field in required_fields:
                if field not in data:
                    return jsonify({
                        "success": False, 
                        "error": f"Missing required field: {field}"
                    }), 400
            
            # Create social message
            message = SocialMessage(
                platform=data["platform"],
                recipient_id=data["recipient_id"],
                content=data["content"],
                message_type=data.get("message_type", "text"),
                media_url=data.get("media_url"),
                translation=data.get("translation"),
                voice_note=data.get("voice_note")
            )
            
            # Send message
            result = social_manager.send_message(message)
            
            if result["success"]:
                return jsonify(result)
            else:
                return jsonify(result), 400
                
        except Exception as e:
            log.error(f"Error sending social message: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/send-translated", methods=["POST"])
    def send_translated_message():
        """Send message with automatic translation"""
        try:
            data = request.get_json()
            
            required_fields = ["platform", "recipient_id", "content", "target_language"]
            for field in required_fields:
                if field not in data:
                    return jsonify({
                        "success": False, 
                        "error": f"Missing required field: {field}"
                    }), 400
            
            # Get translation from existing translate endpoint
            translation_response = app.test_client().post("/api/spell/translate", 
                                                         json={"text": data["content"]})
            
            if translation_response.status_code == 200:
                translation_data = translation_response.get_json()
                translated_content = translation_data.get("hogwarts_latin", data["content"])
            else:
                translated_content = data["content"]
            
            # Create social message with translation
            message = SocialMessage(
                platform=data["platform"],
                recipient_id=data["recipient_id"],
                content=data["content"],
                translation=translated_content,
                message_type=data.get("message_type", "text"),
                media_url=data.get("media_url")
            )
            
            # Send message
            result = social_manager.send_message(message)
            
            if result["success"]:
                return jsonify({
                    "success": True,
                    "original_content": data["content"],
                    "translated_content": translated_content,
                    "message_id": result.get("message_id") or result.get("tweet_id") or result.get("conversation_id")
                })
            else:
                return jsonify(result), 400
                
        except Exception as e:
            log.error(f"Error sending translated message: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/send-voice", methods=["POST"])
    def send_voice_message():
        """Convert text to speech and send as voice note"""
        try:
            data = request.get_json()
            
            required_fields = ["platform", "recipient_id", "text"]
            for field in required_fields:
                if field not in data:
                    return jsonify({
                        "success": False, 
                        "error": f"Missing required field: {field}"
                    }), 400
            
            # Generate speech using existing TTS endpoint
            tts_response = app.test_client().post("/api/vox-animus/speak", 
                                                json={
                                                    "text": data["text"],
                                                    "voice": data.get("voice", "default"),
                                                    "format": "base64"
                                                })
            
            if tts_response.status_code == 200:
                tts_data = tts_response.get_json()
                audio_data = tts_data.get("audio_base64")
                
                if audio_data:
                    # Create social message with voice note
                    message = SocialMessage(
                        platform=data["platform"],
                        recipient_id=data["recipient_id"],
                        content=data["text"],
                        message_type="audio",
                        voice_note=audio_data
                    )
                    
                    # Send message
                    result = social_manager.send_message(message)
                    
                    if result["success"]:
                        return jsonify({
                            "success": True,
                            "message_type": "voice_note",
                            "original_text": data["text"],
                            "message_id": result.get("message_id")
                        })
                    else:
                        return jsonify(result), 400
                else:
                    return jsonify({"success": False, "error": "Failed to generate audio"}), 500
            else:
                return jsonify({"success": False, "error": "TTS generation failed"}), 500
                
        except Exception as e:
            log.error(f"Error sending voice message: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/broadcast", methods=["POST"])
    def broadcast_message():
        """Broadcast message to multiple platforms/recipients"""
        try:
            data = request.get_json()
            
            if "platforms" not in data or "content" not in data:
                return jsonify({
                    "success": False, 
                    "error": "Missing required fields: platforms, content"
                }), 400
            
            results = {}
            
            for platform_config in data["platforms"]:
                platform = platform_config["platform"]
                recipients = platform_config.get("recipients", [])
                
                if platform not in social_manager.get_supported_platforms():
                    results[platform] = {
                        "success": False,
                        "error": f"Platform {platform} not enabled"
                    }
                    continue
                
                platform_results = []
                
                for recipient in recipients:
                    message = SocialMessage(
                        platform=platform,
                        recipient_id=recipient,
                        content=data["content"],
                        translation=data.get("translation"),
                        message_type=data.get("message_type", "text")
                    )
                    
                    result = social_manager.send_message(message)
                    platform_results.append({
                        "recipient": recipient,
                        "result": result
                    })
                
                results[platform] = platform_results
            
            return jsonify({
                "success": True,
                "broadcast_results": results
            })
            
        except Exception as e:
            log.error(f"Error broadcasting message: {e}")
            return jsonify({"success": False, "error": str(e)}), 500
    
    @app.route("/api/social/templates", methods=["GET"])
    def get_message_templates():
        """Get predefined message templates"""
        templates = {
            "greetings": {
                "casual": "Hey there! 👋",
                "formal": "Good day! I hope this message finds you well.",
                "hogwarts": "Greetings from Hogwarts! 🏰✨",
                "business": "Hello, I hope you're having a productive day."
            },
            "farewells": {
                "casual": "Talk to you later! 👋",
                "formal": "Thank you for your time. Have a wonderful day.",
                "hogwarts": "Until we meet again at Hogwarts! 🦉⚡",
                "business": "Best regards and have a great day."
            },
            "announcements": {
                "new_feature": "🎉 Exciting news! We've just launched a new feature that...",
                "update": "📢 Quick update: Things are progressing well with...",
                "hogwarts_event": "🏰 Hogwarts announcement: A special event is coming up!",
                "business_update": "📈 Business update: We're pleased to share that..."
            },
            "translations": {
                "hogwarts_latin": "This message has been translated to Hogwarts Latin for that magical touch! ✨",
                "multilingual": "Available in multiple languages for our global community! 🌍",
                "magical": "Adding a sprinkle of magic to your messages! 🪄"
            }
        }
        
        return jsonify({
            "success": True,
            "templates": templates
        })
    
    log.info("Social media routes initialized successfully")
