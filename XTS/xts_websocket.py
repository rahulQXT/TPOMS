# -*- coding: utf-8 -*-
"""
Created on Wed Feb  4 12:02:12 2026

@author: Administrator
"""

# xts_websocket.py
import socketio
import json
from typing import Dict, Callable, Optional, Any
from enum import Enum
import logging
from datetime import datetime
import queue
import threading
import time
from threading import Lock

# Import your logging setup
from common.logging_setup import EntityLogger


class SessionState(Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTED = "CONNECTED"
    LOGGING_IN = "LOGGING_IN"
    LOGGED_IN = "LOGGED_IN"
    READY_TO_TRADE = "READY_TO_TRADE"


class OrderSide(Enum):
    BUY = "Buy"
    SELL = "Sell"
    NONE = "None"


class OrderType(Enum):
    LIMIT = "Limit"
    MARKET = "Market"
    STOP = "Stop"
    STOPLIMIT = "StopLimit"


class XTSWebSocketClient:
    def __init__(self, base_url: str, auth_token: str, user_id: str, interactive_path: str = "", entity_logger: EntityLogger = None):
        self.base_url = base_url
        self.auth_token = auth_token
        self.user_id = user_id
        self.interactive_path = interactive_path
        
        self.logger = EntityLogger(
            broker="xts_socketio",
            entity=user_id,
            component="TPOMS"
        )
        self.logger.info("XTSWebSocketClient INIT | XTS SocketIO starting")
        
        # Socket.IO client
        self.sio = socketio.Client(
            reconnection=True,
            reconnection_attempts=5,
            reconnection_delay=1,
            reconnection_delay_max=5,
            logger=True,
            engineio_logger=False
        )
        
        # Event handlers
        self.order_handler = None
        self.trade_handler = None
        self.position_handler = None
        self.session_state_handler = None
        
        # Current session state
        self.session_state = SessionState.DISCONNECTED
        
        # Register event handlers
        self._register_events()
    
    def _register_events(self):
        """Register Socket.IO event handlers"""
        
        @self.sio.event
        def connect():
            self.logger.info("Connected to XTS WebSocket")
            self._set_session_state(SessionState.CONNECTED)
        
        @self.sio.event
        def disconnect():
            self.logger.info("Disconnected from XTS WebSocket")
            self._set_session_state(SessionState.DISCONNECTED)
        
        @self.sio.event
        def connect_error(data):
            self.logger.error(f"Connection error: {data}")
            self._set_session_state(SessionState.DISCONNECTED)
        
        @self.sio.on('joined')
        def on_joined(data):
            self.logger.info(f"Joined: {data}")
            self._set_session_state(SessionState.READY_TO_TRADE)
        
        @self.sio.on('order')
        def on_order(data):
            self.logger.info(f"Order received: {data}")
            if self.order_handler:
                try:
                    order_data = json.loads(data) if isinstance(data, str) else data
                    self.order_handler(order_data)
                except Exception as e:
                    self.logger.error(f"Error processing order: {e}")
        
        @self.sio.on('trade')
        def on_trade(data):
            
            if self.trade_handler:
                try:
                    self.logger.info(f"Trade received: {data}")
                    trade_data = json.loads(data) if isinstance(data, str) else data
                    self.trade_handler(trade_data)
                except Exception as e:
                    self.logger.error(f"Error processing trade: {e}")
        
        @self.sio.on('position')
        def on_position(data):
            self.logger.info(f"Position received: {data}")
            if self.position_handler:
                try:
                    position_data = json.loads(data) if isinstance(data, str) else data
                    self.position_handler(position_data)
                except Exception as e:
                    self.logger.error(f"Error processing position: {e}")
    
    def _set_session_state(self, state: SessionState):
        """Set session state and notify handler"""
        self.session_state = state
        if self.session_state_handler:
            self.session_state_handler(state)
    
    def connect(self):
        """Connect to XTS WebSocket"""
        try:
            # Prepare query parameters
            query_params = {
                'token': self.auth_token,
                'userID': self.user_id,
                'apiType': 'INTERACTIVE'
            }
            
            if self.base_url and not self.base_url.endswith('/'):
                self.base_url += '/'
            
            endpoint = self.base_url + "=?token=" + self.auth_token + "&userID=" + self.user_id + "&apiType=INTERACTIVE"
            
            print(endpoint);
            
            # Prepare connection options
            #options = {
            #    'transports': ['websocket'],
            #    'query': query_params
            #}
            
            # Set socket.io path
            if self.interactive_path:
                socketio_path = f"/{self.interactive_path}/socket.io"
            else:
                socketio_path = "/socket.io"
            
            
            print(socketio_path);
            # Connect to WebSocket
            self.sio.connect(
                endpoint,
                transports = 'websocket',
                socketio_path=socketio_path
            )
            
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect: {e}")
            return False
    
    def disconnect(self):
        """Disconnect from XTS WebSocket"""
        try:
            self.sio.disconnect()
            return True
        except Exception as e:
            self.logger.error(f"Error disconnecting: {e}")
            return False
    
    def is_connected(self) -> bool:
        """Check if WebSocket is connected"""
        return self.sio.connected
    
    def get_session_state(self) -> SessionState:
        """Get current session state"""
        return self.session_state
    
    def set_order_handler(self, handler: Callable[[Dict], None]):
        """Set order event handler"""
        self.order_handler = handler
    
    def set_trade_handler(self, handler: Callable[[Dict], None]):
        """Set trade event handler"""
        self.trade_handler = handler
    
    def set_position_handler(self, handler: Callable[[Dict], None]):
        """Set position event handler"""
        self.position_handler = handler
    
    def set_session_state_handler(self, handler: Callable[[SessionState], None]):
        """Set session state handler"""
        self.session_state_handler = handler
    
    def wait(self):
        """Wait for events"""
        self.sio.wait()