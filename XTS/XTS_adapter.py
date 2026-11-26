# xts_adapter.py
"""
XTS Adapter for TPOMS

Responsibilities:
- Auto-login to XTS with TOTP support
- Handle PLACE / MODIFY / CANCEL orders via XTS API
- Start WebSocket for order updates
- Cache Blitz request data
- Proper error handling via mapper
"""

# ============================================================
# Standard imports
# ============================================================
import json
import time
from typing import Any, Dict, Optional, Tuple

# ============================================================
# Project imports
# ============================================================
from common import config
from common.redis_client import RedisClient
from common.message_formatter import MessageFormatter
from common.broker_order_mapper import OrderLog
from common.logging_setup import EntityLogger

# XTS imports
from XTS.XTSClient import XTSClient
from XTS.order_api import ExchangeSegment, OrderType, OrderSide, ProductType, TimeInForce

# ============================================================
# XTS Mapper
# ============================================================
class XTSMapper:
    """Mapper for XTS broker operations"""
    
    # Exchange mapping
    EXCHANGE_MAP = {
        "NSECM": ExchangeSegment.NSECM,
        "NSEFO": ExchangeSegment.NSEFO,
        "NSECD": ExchangeSegment.NSECD,
        "BSECM": ExchangeSegment.BSECM,
        "BSEFO": ExchangeSegment.BSEFO,
        "BSECD": ExchangeSegment.BSECD,
        "MCXFO": ExchangeSegment.MCXFO,
    }
    
    # Order type mapping
    ORDER_TYPE_MAP = {
        "LIMIT": OrderType.LIMIT,
        "MARKET": OrderType.MARKET,
        "STOPMARKET": OrderType.STOPMARKET,
        "STOPLIMIT": OrderType.STOPLIMIT,
    }
    
    # Order side mapping
    ORDER_SIDE_MAP = {
        "BUY": OrderSide.BUY,
        "SELL": OrderSide.SELL,
    }
    
    # Product type mapping
    PRODUCT_TYPE_MAP = {
        "NRML": ProductType.NRML,
        "MIS": ProductType.MIS,
        "CNC": ProductType.CNC,
    }
    
    # Time in force mapping
    TIME_IN_FORCE_MAP = {
        "DAY": TimeInForce.DAY,
        "IOC": TimeInForce.IOC,
        "GTC": TimeInForce.GTC,
        "GFD": TimeInForce.GFD,
    }
    
    # Status mapping
    STATUS_MAP = {
        "PendingNew": "PendingNew",
        "New": "New",
        "PendingReplaced": "PendingReplaced",
        "PendingReplace": "PendingReplaced",
        "Replaced": "Replaced",
        "PendingCancelled": "PendingCancelled",
        "PendingCancel": "PendingCancelled",
        "Cancelled": "Cancelled",
        "Rejected": "Rejected",
        "Filled": "Filled",
        "PartiallyFilled": "PartiallyFilled",
        "Triggered": "Triggered",
    }
    
    @staticmethod
    def _get_enum_value(enum_map, value, default=None):
        """Get enum value from mapping"""
        if not value:
            return default
        return enum_map.get(str(value).upper())
    
    @staticmethod
    def to_xts_place_order(blitz_data: Dict) -> Dict:
        """Convert Blitz PLACE_ORDER to XTS parameters"""
        
        # Validate required fields
        required_fields = [
            "ExchangeSegment", "ExchangeInstrumentID", "OrderSide",
            "OrderType", "ProductType", "OrderQuantity", "LimitPrice"
        ]
        
        print(blitz_data.get("ExchangeClientID"))

        for field in required_fields:
            if field not in blitz_data:
                raise ValueError(f"Missing required field: {field}")
        
        blitz_order_id = blitz_data.get("BlitzAppOrderID", "")
        if blitz_order_id is None:
             blitz_order_id = ""
        else:
             # Convert to string if it's not already
             blitz_order_id = str(blitz_order_id)
        
        params = {
            "exchange_segment": XTSMapper._get_enum_value(
                XTSMapper.EXCHANGE_MAP, blitz_data["ExchangeSegment"]
            ),
            "exchange_instrument_id": int(blitz_data["ExchangeInstrumentID"]),
            "order_side": XTSMapper._get_enum_value(
                XTSMapper.ORDER_SIDE_MAP, blitz_data["OrderSide"]
            ),
            "order_type": XTSMapper._get_enum_value(
                XTSMapper.ORDER_TYPE_MAP, blitz_data["OrderType"]
            ),
            "product_type": XTSMapper._get_enum_value(
                XTSMapper.PRODUCT_TYPE_MAP, blitz_data["ProductType"]
            ),
            "order_quantity": int(blitz_data["OrderQuantity"]),
            "limit_price": float(blitz_data["LimitPrice"]),
            "order_unique_identifier": blitz_order_id,
            "stop_price": float(blitz_data.get("StopPrice") or 0),
            "time_in_force": XTSMapper._get_enum_value(
                XTSMapper.TIME_IN_FORCE_MAP, 
                blitz_data.get("TimeInForce"), 
                TimeInForce.DAY
            ),
            "disclosed_quantity": int(blitz_data.get("DisclosedQuantity") or 0),
            "client_id": blitz_data.get("ExchangeClientID") or "",
            "is_pro": bool(blitz_data.get("IsPro")) or False,
        }
        
        return params
    
    @staticmethod
    def to_xts_modify_order(blitz_data: Dict) -> Dict:
        """Convert Blitz MODIFY_ORDER to XTS parameters"""
        
        # Validate required fields
        required_fields = ["ExchangeOrderID", "BlitzAppOrderID"]
        
        for field in required_fields:
            if field not in blitz_data:
                raise ValueError(f"Missing required field: {field}")
        
        # Get BlitzAppOrderID and ensure it's a string
        blitz_order_id = blitz_data.get("BlitzAppOrderID", "")
        if blitz_order_id is None:
            blitz_order_id = ""
        else:
        # Convert to string if it's not already
            blitz_order_id = str(blitz_order_id)
        
        params = {
            "app_order_id": blitz_data["ExchangeOrderID"],
            "modified_product_type": XTSMapper._get_enum_value(
                XTSMapper.PRODUCT_TYPE_MAP, 
                blitz_data.get("ModifiedProductType"),
                ProductType.NRML
            ),
            "modified_order_type": XTSMapper._get_enum_value(
                XTSMapper.ORDER_TYPE_MAP, 
                blitz_data.get("ModifiedOrderType"),
                OrderType.LIMIT
            ),
            "modified_order_quantity": int(
                blitz_data.get("ModifiedOrderQuantity") or 
                blitz_data.get("OrderQuantity", 0)
            ),
            "modified_limit_price": float(
                blitz_data.get("ModifiedLimitPrice") or 
                blitz_data.get("LimitPrice", 0)
            ),
            "order_unique_identifier": blitz_order_id,
            "modified_stop_price": float(blitz_data.get("ModifiedStopPrice") or 0),
            "modified_time_in_force": XTSMapper._get_enum_value(
                XTSMapper.TIME_IN_FORCE_MAP, 
                blitz_data.get("ModifiedTimeInForce"),
                TimeInForce.DAY
            ),
            "modified_disclosed_quantity": int(
                blitz_data.get("ModifiedDisclosedQuantity") or 0
            ),
            "client_id": blitz_data.get("ExchangeClientID") or "",
            "is_pro": bool(blitz_data.get("IsPro")) or False,
        }
        
        return params
    
    @staticmethod
    def to_order_log(blitz_data: Dict, xts_data: Dict = None, 
                    status: str = "", error_msg: str = "") -> OrderLog:
        """Create OrderLog from Blitz and XTS data"""
        
      #  print("------------xts_data-----------------")
      #  print(xts_data)
      #  print("-------------xts_data----------------")
        
        order_log = OrderLog()
        
        # Set Blitz fields
        if blitz_data:
            order_log.BlitzAppOrderID = blitz_data.get("BlitzAppOrderID", "")
            order_log.Account = blitz_data.get("Account", "")
            order_log.ExchangeClientID = blitz_data.get("ExchangeClientID", "")
            order_log.ExchangeSegment = blitz_data.get("ExchangeSegment", "")
            order_log.ExchangeInstrumentID = blitz_data.get("ExchangeInstrumentID", 0)
            order_log.OrderSide = blitz_data.get("OrderSide", "")
            order_log.OrderType = blitz_data.get("OrderType", "")
            order_log.ProductType = blitz_data.get("ProductType", "")
            order_log.TimeInForce = blitz_data.get("TimeInForce", "")
            order_log.OrderQuantity = int(blitz_data.get("OrderQuantity") or 0)
            order_log.OrderPrice = float(blitz_data.get("LimitPrice") or 0)
            order_log.OrderStopPrice = float(blitz_data.get("StopPrice") or 0)
            order_log.OrderDisclosedQuantity = int(blitz_data.get("DisclosedQuantity") or 0)
        
        # Set XTS fields
        if xts_data:
            if "result" in xts_data:
                result = xts_data.get("result", {})
            else:
                # WebSocket format - data is direct
                result = xts_data
                
            #print("-------------result----------------")
            #print(result)
            #print("--------------result---------------")
            order_log.ExchangeOrderID = result.get("AppOrderID", "")
            order_log.OrderStatus = XTSMapper.STATUS_MAP.get(
                result.get("OrderStatus", "")
            )
            order_log.ExecutionID = int(result.get("ExecutionID") or 0)
            order_log.CumulativeQuantity = int(result.get("CumulativeQuantity") or 0)
            order_log.LeavesQuantity = int(result.get("LeavesQuantity") or 0)
            order_log.OrderAverageTradedPrice = float(result.get("AveragePrice") or 0)
            order_log.LastUpdateDateTime = result.get("LastUpdateDateTime", "")
            order_log.ExchangeTransactTime = result.get("ExchangeTransactTime", "")
            order_log.CancelRejectReason = result.get("CancelRejectReason", "")
                        
            order_log.LastTradedPrice = float(result.get("LastTradedPrice") or 0)
            order_log.LastTradedQuantity = int(result.get("LastTradedQuantity") or 0)
            
        # Set status and error if provided
        if status:
            order_log.OrderStatus = status
            order_log.ExecutionType = status
        
        if error_msg:
            order_log.CancelRejectReason = error_msg
        
        return order_log
    
    @staticmethod
    def error_to_orderlog(error_msg: str, blitz_data: Dict = None, 
                         entity_id: str = None) -> OrderLog:
        """Create error OrderLog"""
        order_log = XTSMapper.to_order_log(blitz_data)
        order_log.EntityId = entity_id or ""
        order_log.OrderStatus = "Rejected"
        order_log.ExecutionType = "Rejected"
        order_log.CancelRejectReason = error_msg
        return order_log
    
    @staticmethod
    def error_to_orderlog_modify_rejected(error_msg: str, blitz_data: Dict = None,
                                         entity_id: str = None) -> OrderLog:
        """Create modify rejected OrderLog"""
        order_log = XTSMapper.to_order_log(blitz_data)
        order_log.EntityId = entity_id or ""
        order_log.OrderStatus = "ReplaceRejected"
        order_log.ExecutionType = "ReplaceRejected"
        order_log.CancelRejectReason = error_msg
        return order_log
    
    @staticmethod
    def error_to_orderlog_cancel_rejected(error_msg: str, blitz_data: Dict = None,
                                         entity_id: str = None) -> OrderLog:
        """Create cancel rejected OrderLog"""
        order_log = XTSMapper.to_order_log(blitz_data)
        order_log.EntityId = entity_id or ""
        order_log.OrderStatus = "CancelRejected"
        order_log.ExecutionType = "CancelRejected"
        order_log.CancelRejectReason = error_msg
        return order_log


# ============================================================
# XTS Adapter
# ============================================================
class XTSAdapter:
    """
    XTS Adapter controlled by TPOMS lifecycle.
    """
    
    def __init__(
        self,
        entity_id: str,
        creds: Dict[str, Any],
        logger: Optional[EntityLogger] = None,
    ):
        self.entity_id = entity_id
        self.creds = creds or {}
        
        # --------------------------------------------------
        # LOGGER
        # --------------------------------------------------
        self.logger = logger or EntityLogger(
            broker="XTS",
            entity=entity_id,
            component="Adapter"
        )
        self.logger.info("Adapter INIT | XTS adapter starting")
        
        # --------------------------------------------------
        # Credentials
        # --------------------------------------------------
        self.api_key = self.creds.get("ApiKey")
        self.secret_key = self.creds.get("ApiSecret")
        self.user_id = self.creds.get("UserId")
        self.source = self.creds.get("Source", "WEBAPI")
        self.qr_code = self.creds.get("TotpSecret", "")
        self.base_url = self.creds.get("BaseURL", "https://ttblaze.iifl.com/")
        self.interactive_path = self.creds.get("InteractivePath", "interactive")
        #self.is_host_lookup = self.creds.get("IsHostLookup", "")
        self.host_lookup_password = self.creds.get("HostLookupPassword", "")
        self.host_lookup_version = self.creds.get("HostLookupVersion", "")
        
        # --------------------------------------------------
        # Redis & Formatter
        # --------------------------------------------------
        self.redis_client = RedisClient()
        self.formatter = MessageFormatter(
            tpoms_name="XTS",
            entity_id=self.entity_id
        )
        
        # --------------------------------------------------
        # Order caches
        # --------------------------------------------------
        self.blitz_to_xts: Dict[str, str] = {}
        self.xts_to_blitz: Dict[str, str] = {}
        self.order_request_data: Dict[str, Dict] = {}
        
        # --------------------------------------------------
        # AUTO LOGIN
        # --------------------------------------------------
        self.logger.info("LOGIN_START | Starting XTS login")
        
        # Build XTS configuration
        xts_config = {
            'base_url': self.base_url,
            'api_key': self.api_key,
            'secret_key': self.secret_key,
            'source': self.source,
            'interactive_path': self.interactive_path,
            'enable_websocket': False,  # Will be started by TPOMS
            #'is_host_lookup': self.is_host_lookup,  # Will be started by TPOMS
            'host_lookup_password': self.host_lookup_password,  # Will be started by TPOMS
            'host_lookup_version': self.host_lookup_version,  # Will be started by TPOMS
        }
        
        if self.qr_code:
            xts_config['qr_code'] = self.qr_code
            
        if self.host_lookup_password:
            xts_config['is_host_lookup'] = True
            xts_config['interactive_path'] = ''
        
        try:
            self.xts_client = XTSClient(xts_config)
            self.xts_client.initialize()
            
            # Get auth token and user ID
            self.auth_token = self.xts_client.auth_api.get_auth_token()
            self.user_id = self.xts_client.auth_api.get_user_id()
            
            self.logger.info(f"LOGIN_SUCCESS | User ID: {self.user_id}")
            
        except Exception as e:
            self.logger.error(f"LOGIN_FAILED | {str(e)}")
            raise RuntimeError(f"XTS login failed: {str(e)}")
        
        # --------------------------------------------------
        # WebSocket (TPOMS controlled)
        # --------------------------------------------------
        self.ws = None
        
        self.logger.info("Adapter READY | XTS adapter initialized")
    
    # ============================================================
    # WebSocket (called by TPOMS)
    # ============================================================
    def _start_websocket(self):
        """Start WebSocket connection"""
        try:
            if not self.xts_client.config.get('enable_websocket', False):
                self.xts_client.config['enable_websocket'] = True
                self.xts_client._initialize_websocket()
            
            # Set up WebSocket handlers
            if self.xts_client.websocket:
                self.xts_client.websocket.set_order_handler(self._handle_ws_order)
                self.xts_client.websocket.set_trade_handler(self._handle_ws_trade)
                self.xts_client.websocket.set_session_state_handler(self._handle_ws_state)
                
                # Connect if not already connected
                if not self.xts_client.websocket.is_connected():
                    self.xts_client.websocket.connect()
                
                self.logger.info("WS_START | XTS WebSocket started")
                self.ws = self.xts_client.websocket
            else:
                self.logger.error("WS_FAILED | WebSocket not available")
                
        except Exception as e:
            self.logger.error(f"WS_START_FAILED | {str(e)}")
    
    def _handle_ws_order(self, order_data: Dict):
        """Handle WebSocket order updates"""
        self.logger.info(
                 f"WS_Order_UPDATE | XTSOrder={order_data} "                        
        )
        
        try:
            blitz_order_id = "0"
            blitz_order_id = str(order_data.get('OrderUniqueIdentifier'))
            app_order_id = order_data.get('AppOrderID')
            order_status = order_data.get('OrderStatus')
            blitz_order_id = str(blitz_order_id)
            
            print(blitz_order_id)
            print(app_order_id)
            print(order_status)
            
            if order_status in ['Filled', 'PartiallyFilled','PendingNew']:
                print(f"Order {blitz_order_id} is {order_status}. Returning early.")
                return
            
            # Update mapping
            if blitz_order_id and app_order_id:
                self.blitz_to_xts[blitz_order_id] = app_order_id
                self.xts_to_blitz[app_order_id] = blitz_order_id
            
            # Get cached request data
            request_data = None
            request_data = self.order_request_data.get(blitz_order_id)
            if blitz_order_id:
                request_data = self.order_request_data.get(blitz_order_id)
            elif app_order_id and app_order_id in self.xts_to_blitz:
                blitz_id = self.xts_to_blitz[app_order_id]
                request_data = self.order_request_data.get(blitz_id)
                           
           
            if request_data:
                # Create OrderLog from WebSocket data
                order_log = XTSMapper.to_order_log(request_data, order_data)
                order_log.OrderStatus = XTSMapper.STATUS_MAP.get(
                    order_status, order_status
                )
                
                # Publish update
                message = self.formatter.order_update(order_log)
                self.redis_client.publish(message)
                
                
                self.logger.info(
                        f"publish Order | Blitz={message} "                        
                 )
                
        except Exception as e:
            self.logger.error(f"WS_ORDER_HANDLE_ERROR | {str(e)}")
    
    def _handle_ws_trade(self, trade_data: Dict):
        """Handle WebSocket trade updates"""
       
        try:
            self.logger.info(
                        f"WS_TRADE_UPDATE | XTSTrade={trade_data} "                        
                    )
            
            blitz_order_id = trade_data.get('OrderUniqueIdentifier')
            app_order_id = trade_data.get('AppOrderID')
            blitz_order_id = str(blitz_order_id)
            
            if blitz_order_id:
                request_data = self.order_request_data.get(blitz_order_id)
                if request_data:
                    # Create OrderLog for trade
                    order_log = XTSMapper.to_order_log(request_data, trade_data)
                    #order_log.OrderStatus = "Filled"  # Trade means filled
                    
                    # Publish update
                    message = self.formatter.order_update(order_log)
                    self.redis_client.publish(message)
                    
                    self.logger.info(
                        f"publish Trade | Blitz={message} "                        
                    )
                    
        except Exception as e:
            self.logger.error(f"WS_TRADE_HANDLE_ERROR | {str(e)}")
    
    def _handle_ws_state(self, state):
        """Handle WebSocket state changes"""
        self.logger.info(f"WS_STATE_CHANGE | {state.value}")
    
    def stop(self):
        """Stop the adapter"""
        try:
            if self.xts_client and self.xts_client.websocket:
                self.xts_client.websocket.disconnect()
            self.logger.info("Adapter STOP | XTS adapter stopped")
        except Exception as e:
            self.logger.error(f"STOP_ERROR | {str(e)}")
    
    # ============================================================
    # Command processing
    # ============================================================
    def process_command(self, payload: Dict[str, Any]):
        """Process commands from TPOMS"""
        action = payload.get("Action")
        blitz_data = payload.get("Data")
        
        self.logger.info(
            "COMMAND | action=%s payload=%s",
            action,
            blitz_data
        )
        
        if action == "PLACE_ORDER":
            self._handle_place_order(blitz_data)
        
        elif action == "MODIFY_ORDER":
            self._handle_modify_order(blitz_data)
        
        elif action == "CANCEL_ORDER":
            self._handle_cancel_order(blitz_data)
        
        else:
            self.logger.warning(f"COMMAND_UNSUPPORTED | action={action}")
    
    # ============================================================
    # PLACE ORDER
    # ============================================================
    def _handle_place_order(self, blitz_data: Dict[str, Any]):
        """Handle place order command"""
        blitz_id = str(blitz_data.get("BlitzAppOrderID"))
        
        # Cache request data
        if blitz_id:
            self.order_request_data[blitz_id] = blitz_data
        
        try:
            # Map to XTS parameters
            params = XTSMapper.to_xts_place_order(blitz_data)
            
            self.logger.info(
                "XTS_REST_OUT | action=PLACE params=%s",
                params
            )
            
            # Call XTS API
            success, response = self.xts_client.order_api.place_order(**params)
            
            if not success:
                error_msg = f"Place order failed: {response}"
                order_log = XTSMapper.error_to_orderlog(
                    error_msg, blitz_data, self.entity_id
                )
                self._publish_order_update(order_log)
                return
            
            # Parse response
            response_data = json.loads(response)
            
            self.logger.info(
                "XTS_REST_IN | action=PLACE response=%s",
                response_data
            )
            
            if response_data.get('type') != 'success':
                error_msg = response_data.get('description', 'Unknown error')
                order_log = XTSMapper.error_to_orderlog(
                    error_msg, blitz_data, self.entity_id
                )
                self._publish_order_update(order_log)
                return
            
           # Extract order ID and update mapping
            result = response_data.get('result', {})
            app_order_id = result.get('AppOrderID', '')
            
            if blitz_id and app_order_id:
                self.blitz_to_xts[blitz_id] = app_order_id
                self.xts_to_blitz[app_order_id] = blitz_id
            
            # Create OrderLog for success
        #    order_log = XTSMapper.to_order_log(blitz_data, response_data)
       #     order_log.OrderStatus = "New"  # Initial status
            
        #    self._publish_order_update(order_log)
            
       #     self.logger.info(
        #        "ORDER_PLACED | blitz=%s xts=%s",
        #        blitz_id, app_order_id
       #     )
            
        except Exception as e:
            self.logger.error(
                f"PLACE_FAILED | {str(e)}",
               exc_info=True
            )
            
       #     order_log = XTSMapper.error_to_orderlog(
      #          str(e), blitz_data, self.entity_id
      #      )
      #      self._publish_order_update(order_log)
    
    # ============================================================
    # MODIFY ORDER
    # ============================================================
    def _handle_modify_order(self, blitz_data: Dict[str, Any]):
        """Handle modify order command"""
        try:
            # Get XTS order ID from mapping
            blitz_id = blitz_data.get("BlitzAppOrderID")
            if not blitz_id:
                raise ValueError("Missing BlitzAppOrderID")
            
            blitz_id = str(blitz_id)
            xts_order_id = self.blitz_to_xts.get(blitz_id)
            if not xts_order_id:
                raise ValueError(f"No mapping for BlitzAppOrderID {blitz_id}")
            
            # Update blitz_data with XTS order ID
            blitz_data["ExchangeOrderID"] = xts_order_id
            
            # Get original request for fallback values
            original_request = self.order_request_data.get(blitz_id, {})
            
            # Map to XTS parameters
            params = XTSMapper.to_xts_modify_order(blitz_data)
            
            self.logger.info(
                "XTS_REST_OUT | action=MODIFY params=%s",
                params
            )
            
            # Call XTS API
            success, response = self.xts_client.order_api.modify_order(**params)
            
            if not success:
                error_msg = f"Modify order failed: {response}"
                order_log = XTSMapper.error_to_orderlog_modify_rejected(
                    error_msg, original_request, self.entity_id
                )
                self._publish_order_update(order_log)
                return
            
            # Parse response
            response_data = json.loads(response)
            
            self.logger.info(
                "XTS_REST_IN | action=MODIFY response=%s",
                response_data
            )
            
           
            
        except Exception as e:
            self.logger.error(
                f"MODIFY_FAILED | {str(e)}",
                exc_info=True
            )
            
            original_request = self.order_request_data.get(
                blitz_data.get("BlitzAppOrderID", ""), {}
            )
            
            order_log = XTSMapper.error_to_orderlog_modify_rejected(
                str(e), original_request, self.entity_id
            )
            self._publish_order_update(order_log)
    
    # ============================================================
    # CANCEL ORDER
    # ============================================================
    def _handle_cancel_order(self, blitz_data: Dict[str, Any]):
        """Handle cancel order command"""
        try:
            # Get XTS order ID from mapping
            blitz_id = blitz_data.get("BlitzAppOrderID")
            if not blitz_id:
                raise ValueError("Missing BlitzAppOrderID")
            
            blitz_id = str(blitz_id)
            xts_order_id = self.blitz_to_xts.get(blitz_id)
            if not xts_order_id:
                raise ValueError(f"No mapping for BlitzAppOrderID {blitz_id}")
            
            # Get original request
            original_request = self.order_request_data.get(blitz_id, {})
            
            self.logger.info(
                "XTS_REST_OUT | action=CANCEL order_id=%s",
                xts_order_id
            )
            
           
            client_id = blitz_data.get("ExchangeClientID")
            is_pro = bool(blitz_data.get("IsPro"))
            
            # Call XTS API
            success, response = self.xts_client.order_api.cancel_order(
                app_order_id=xts_order_id,
                order_unique_identifier=blitz_id,
                client_id = str(client_id),
                is_pro = is_pro
            )
            
            if not success:
                error_msg = f"Cancel order failed: {response}"
                order_log = XTSMapper.error_to_orderlog_cancel_rejected(
                    error_msg, original_request, self.entity_id
                )
                self._publish_order_update(order_log)
                return
            
            # Parse response
            response_data = json.loads(response)
            
            self.logger.info(
                "XTS_REST_IN | action=CANCEL response=%s",
                response_data
            )
            
            if response_data.get('type') != 'success':
                error_msg = response_data.get('description', 'Unknown error')
                order_log = XTSMapper.error_to_orderlog_cancel_rejected(
                    error_msg, original_request, self.entity_id
                )
                self._publish_order_update(order_log)
                return
            
           
            
        except Exception as e:
            self.logger.error(
                f"CANCEL_FAILED | {str(e)}",
                exc_info=True
            )
            
            original_request = self.order_request_data.get(
                blitz_data.get("BlitzAppOrderID", ""), {}
            )
            
            order_log = XTSMapper.error_to_orderlog_cancel_rejected(
                str(e), original_request, self.entity_id
            )
            self._publish_order_update(order_log)
    
    # ============================================================
    # Publish order update
    # ============================================================
    def _publish_order_update(self, order_log: OrderLog):
        """Publish order update to Redis"""
        try:
            message = self.formatter.order_update(order_log)
            self.redis_client.publish(message)
            
            self.logger.info(
                "ORDER_UPDATE_PUBLISHED | status=%s blitz=%s",
                order_log.OrderStatus, order_log.BlitzAppOrderID
            )
        except Exception as e:
            self.logger.error(f"PUBLISH_FAILED | {str(e)}")
    
    @property
    def websocket(self):
        """Get WebSocket instance"""
        return self.ws
    
    @property
    def access_token(self):
        """Get access token for authentication check"""
        return self.auth_token if hasattr(self, 'auth_token') else None
    
    @property
    def login_error_message(self):
        """Get login error message if any"""
        if not self.auth_token:
            return "XTS login failed: No authentication token"
        return ""