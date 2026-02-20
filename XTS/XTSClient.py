# -*- coding: utf-8 -*-
"""
Created on Wed Feb  4 11:58:28 2026

@author: Administrator
"""

# main.py
import json
import time
from typing import Dict, Any
from XTS.auth_api import XTSAuthAPI
from XTS.order_api import XTSOrderAPI, ExchangeSegment, OrderType, OrderSide, ProductType, TimeInForce
from XTS.xts_websocket import XTSWebSocketClient, SessionState


class XTSClient:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.auth_api = None
        self.order_api = None
        self.websocket = None
        
        # Order tracking
        self.blitz_order_status = {}
        self.app_order_mapping = {}
        self.trade_message_cache = {}
    
    def initialize(self):
        """Initialize the XTS client"""
        # Initialize Auth API
        self.auth_api = XTSAuthAPI(
            base_url=self.config['base_url'],
            api_key=self.config['api_key'],
            secret_key=self.config['secret_key'],
            source=self.config['source']
        )
        
        # Perform host lookup if needed
        if self.config.get('host_lookup_password'):
            success, unique_key, connection_string = self.auth_api.host_lookup(
                password=self.config['host_lookup_password'],
                version=self.config['host_lookup_version']
            )
            
            if success:
                self.config['base_url'] = connection_string
                self.config['unique_key'] = unique_key
            else:
                raise Exception(f"Host lookup failed: {connection_string}")
        
        # Create session
        success, response = self.auth_api.create_session(
            interactive_path=self.config.get('interactive_path', ''),
            unique_key=self.config.get('unique_key', ''),
            qr_code=self.config.get('qr_code', '')
        )
        
        if not success:
            raise Exception(f"Session creation failed: {response}")
        
        print(f"Session created successfully. User ID: {self.auth_api.get_user_id()}")
        
        # Initialize Order API
        self.order_api = XTSOrderAPI(
            base_url=self.config['base_url'],
            auth_token=self.auth_api.get_auth_token(),
            interactive_path=self.config.get('interactive_path', '')
        )
        
        # Initialize WebSocket if needed
        if self.config.get('enable_websocket', True):
            self._initialize_websocket()
    
    def _initialize_websocket(self):
        """Initialize WebSocket connection"""
        self.websocket = XTSWebSocketClient(
            base_url=self.config['base_url'].replace('https://', 'wss://').replace('http://', 'ws://'),
            auth_token=self.auth_api.get_auth_token(),
            user_id=self.auth_api.get_user_id(),
            interactive_path=self.config.get('interactive_path', '')
        )
        
        # Set WebSocket handlers
        self.websocket.set_order_handler(self._handle_order_message)
        self.websocket.set_trade_handler(self._handle_trade_message)
        self.websocket.set_session_state_handler(self._handle_session_state)
        
        # Connect WebSocket
        if self.websocket.connect():
            print("WebSocket connected successfully")
        else:
            print("Failed to connect WebSocket")
    
    def _handle_order_message(self, order_data: Dict):
        """Handle order messages from WebSocket"""
        print(order_data)
        try:
            # Extract order information
            app_order_id = order_data.get('AppOrderID', '')
            blitz_order_id = order_data.get('OrderUniqueIdentifier', '')
            order_status = order_data.get('OrderStatus', '')
            exchange_instrument_id = order_data.get('ExchangeInstrumentID', 0)
            order_side = order_data.get('OrderSide', '')
            order_quantity = order_data.get('OrderQuantity', 0)
            leaves_quantity = order_data.get('LeavesQuantity', 0)
            cumulative_quantity = order_data.get('CumulativeQuantity', 0)
            
            # Update order mapping
            if blitz_order_id:
                self.app_order_mapping[blitz_order_id] = app_order_id
            
            # Update order status
            if blitz_order_id and blitz_order_id in self.blitz_order_status:
                self.blitz_order_status[blitz_order_id]['status'] = order_status
                self.blitz_order_status[blitz_order_id]['leaves_quantity'] = leaves_quantity
                self.blitz_order_status[blitz_order_id]['cumulative_quantity'] = cumulative_quantity
            
            # Process based on order status
            if order_status == 'New':
                print(f"New order accepted: {app_order_id}")
                # Add your order acceptance logic here
                
            elif order_status == 'Replaced':
                print(f"Order replaced: {app_order_id}")
                # Add your order replace logic here
                
            elif order_status == 'Cancelled':
                print(f"Order cancelled: {app_order_id}")
                # Add your order cancellation logic here
                
            elif order_status == 'Rejected':
                print(f"Order rejected: {app_order_id}")
                # Add your order rejection logic here
                
            elif order_status == 'Filled':
                print(f"Order filled: {app_order_id}")
                # Add your order fill logic here
                
            elif order_status == 'PartiallyFilled':
                print(f"Order partially filled: {app_order_id}")
                # Add your partial fill logic here
            
        except Exception as e:
            print(f"Error processing order message: {e}")
    
    def _handle_trade_message(self, trade_data: Dict):
        """Handle trade messages from WebSocket"""
        try:
            # Extract trade information
            app_order_id = trade_data.get('AppOrderID', '')
            blitz_order_id = trade_data.get('OrderUniqueIdentifier', '')
            execution_id = trade_data.get('ExecutionID', '')
            last_traded_price = trade_data.get('LastTradedPrice', 0.0)
            last_traded_quantity = trade_data.get('LastTradedQuantity', 0)
            
            print(f"Trade executed - Order: {app_order_id}, "
                  f"Price: {last_traded_price}, Quantity: {last_traded_quantity}")
            
            # Update trade cache if needed
            if blitz_order_id in self.trade_message_cache:
                # Handle sequence mismatch
                pass
            
        except Exception as e:
            print(f"Error processing trade message: {e}")
    
    def _handle_session_state(self, state: SessionState):
        """Handle session state changes"""
        print(f"Session state changed: {state.value}")
        
        if state == SessionState.READY_TO_TRADE:
            print("Ready to trade!")
    
    def place_sample_order(self):
        """Place a sample order"""
        if not self.order_api:
            print("Order API not initialized")
            return
        
        try:
            success, response = self.order_api.place_order(
                exchange_segment=ExchangeSegment.NSECM,
                exchange_instrument_id=2885,  # RELIANCE
                product_type=ProductType.NRML,
                order_type=OrderType.LIMIT,
                order_side=OrderSide.BUY,
                order_quantity=1,
                limit_price=2500.0,
                order_unique_identifier="TEST_ORDER_001"
            )
            
            if success:
                print(f"Order placed successfully: {response}")
                data = json.loads(response)
                app_order_id = data['result'].get('AppOrderID', '')
                return app_order_id
            else:
                print(f"Failed to place order: {response}")
                
        except Exception as e:
            print(f"Error placing order: {e}")
    
    def get_trade_history(self):
        """Get trade history"""
        if not self.order_api:
            print("Order API not initialized")
            return
        
        success, trades, response = self.order_api.fetch_trades_history()
        
        if success:
            print(f"Found {len(trades)} trades")
            for trade in trades[:5]:  # Show first 5 trades
                print(f"Trade: {trade.get('ExchangeOrderID')} - "
                      f"{trade.get('OrderSide')} {trade.get('OrderQuantity')} @ "
                      f"{trade.get('LastTradedPrice')}")
        else:
            print(f"Failed to fetch trades: {response}")
    
    def run(self):
        """Run the client"""
        try:
            # Keep running to process WebSocket messages
            if self.websocket and self.websocket.is_connected():
                print("Press Ctrl+C to exit")
                self.websocket.wait()
            else:
                print("WebSocket not connected. Exiting...")
                
        except KeyboardInterrupt:
            print("\nShutting down...")
            if self.websocket:
                self.websocket.disconnect()


# Configuration
CONFIG = {
    'base_url': '',  # Replace with actual URL
    'api_key': '',
    'secret_key': '',
    'source': 'WEBAPI',
    'interactive_path': 'interactive',
    'enable_websocket': True,
    # Optional TOTP configuration
    # 'qr_code': 'YOUR_TOTP_QR_CODE_SECRET',
    # Host lookup configuration (if needed)
    # 'is_host_lookup': True,
    # 'host_lookup_password': 'password',
    # 'host_lookup_version': 'version'
}


#if __name__ == "__main__":
    # Create and run XTS client
    #client = XTSClient(CONFIG)
    
    #try:
        # Initialize client
    #    client.initialize()
        
        # Place a sample order
        # order_id = client.place_sample_order()
        
        # Get trade history
        # client.get_trade_history()
        
        # Run to process WebSocket messages
     #   client.run()
        
    #except Exception as e:
     #   print(f"Error: {e}")