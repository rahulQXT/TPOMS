# -*- coding: utf-8 -*-
"""
Created on Wed Feb  4 11:55:03 2026

@author: Administrator
"""

# order_api.py
import requests
import json
from typing import Dict, List, Optional, Tuple
from enum import Enum
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class OrderType(Enum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"
    STOPMARKET = "STOPMARKET"
    STOPLIMIT = "STOPLIMIT"
    MARKETLIMIT = "MARKETLIMIT"


class OrderSide(Enum):
    BUY = "BUY"
    SELL = "SELL"


class TimeInForce(Enum):
    DAY = "DAY"
    IOC = "IOC"
    GTC = "GTC"
    GFD = "DAY"


class ProductType(Enum):
    NRML = "NRML"
    MIS = "MIS"
    CNC = "CNC"


class ExchangeSegment(Enum):
    NSECM = "NSECM"
    NSEFO = "NSEFO"
    NSECD = "NSECD"
    BSECM = "BSECM"
    BSEFO = "BSEFO"
    BSECD = "BSECD"
    MCXFO = "MCXFO"


class OrderStatus(Enum):
    PENDING_NEW = "PendingNew"
    NEW = "New"
    PENDING_REPLACE = "PendingReplaced"
    REPLACED = "Replaced"
    PENDING_CANCEL = "PendingCancelled"
    CANCELLED = "Cancelled"
    REJECTED = "Rejected"
    FILLED = "Filled"
    PARTIALLY_FILLED = "PartiallyFilled"
    TRIGGERED = "Triggered"


class XTSOrderAPI:
    def __init__(self, base_url: str, auth_token: str, interactive_path: str = ""):
        self.base_url = base_url
        self.auth_token = auth_token
        self.interactive_path = interactive_path
        self.session = requests.Session()
        self.session.verify = False
        self.session.headers.update({
            'Content-Type': 'application/json',
            'authorization': self.auth_token,
            'x-compression': 'yes'
        })
    
    def place_order(self,
                   exchange_segment: ExchangeSegment,
                   exchange_instrument_id: int,
                   product_type: ProductType,
                   order_type: OrderType,
                   order_side: OrderSide,
                   order_quantity: int,
                   limit_price: float,
                   order_unique_identifier: str,
                   stop_price: float = 0.0,
                   time_in_force: TimeInForce = TimeInForce.DAY,
                   disclosed_quantity: int = 0,
                   client_id: str = "",
                   is_pro: bool = False) -> Tuple[bool, str]:
        """Place a new order"""
        print("ClientID" + client_id);
        print("is_pro" + str(is_pro));
        params = {
            "exchangeSegment": exchange_segment.value,
            "exchangeInstrumentID": exchange_instrument_id,
            "productType": product_type.value,
            "orderType": order_type.value,
            "orderSide": order_side.value,
            "timeInForce": time_in_force.value,
            "disclosedQuantity": disclosed_quantity,
            "orderQuantity": order_quantity,
            "limitPrice": limit_price,
            "stopPrice" : stop_price,
            "orderUniqueIdentifier": order_unique_identifier
        }
        
        
        if stop_price > 0:
            params["stopPrice"] = stop_price
        
        # Handle client ID for dealer/pro accounts
        if client_id and client_id != "1":
            params["clientID"] = client_id
        elif is_pro or client_id == "1":
            params["clientID"] = "*****"
        
        url = f"{self.base_url}{self.interactive_path}/orders"
        
        try:
            response = self.session.post(url, json=params)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    return True, json.dumps(data)
            
            return False, response.text
            
        except Exception as e:
            return False, str(e)
    
    def modify_order(self,
                    app_order_id: str,
                    modified_product_type: ProductType,
                    modified_order_type: OrderType,
                    modified_order_quantity: int,
                    modified_limit_price: float,
                    order_unique_identifier: str,
                    modified_stop_price: float = 0.0,
                    modified_time_in_force: TimeInForce = TimeInForce.DAY,
                    modified_disclosed_quantity: int = 0,
                    client_id: str = "",
                    is_pro: bool = False) -> Tuple[bool, str]:
        """Modify an existing order"""
        
        params = {
            "appOrderID": app_order_id,
            "modifiedProductType": modified_product_type.value,
            "modifiedOrderType": modified_order_type.value,
            "modifiedOrderQuantity": modified_order_quantity,
            "modifiedDisclosedQuantity": modified_disclosed_quantity,
            "modifiedLimitPrice": modified_limit_price,
            "modifiedStopPrice": modified_stop_price,
            "modifiedTimeInForce": modified_time_in_force.value,
            "orderUniqueIdentifier": order_unique_identifier
        }
        
        
        # Handle client ID for dealer/pro accounts
        if client_id and client_id != "1":
            params["clientID"] = client_id
        elif is_pro or client_id == "1":
            params["clientID"] = "*****"
        
        url = f"{self.base_url}{self.interactive_path}/orders"
        
        try:
            response = self.session.put(url, json=params)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    return True, json.dumps(data)
            
            return False, response.text
            
        except Exception as e:
            return False, str(e)
    
    def cancel_order(self,
                    app_order_id: str,
                    order_unique_identifier: str,
                    client_id: str = "",
                    is_pro: bool = False) -> Tuple[bool, str]:
        """Cancel an existing order"""
        
        route = f"orders?appOrderID={app_order_id}&orderUniqueIdentifier={order_unique_identifier}"
        
        if client_id and client_id != "1":
            route += f"&clientID={client_id}"
        elif is_pro or client_id == "1":
            route += "&clientID=*****"
        
        url = f"{self.base_url}{self.interactive_path}/{route}"
        
        try:
            response = self.session.delete(url)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    return True, json.dumps(data)
            
            return False, response.text
            
        except Exception as e:
            return False, str(e)
    
    def fetch_order_history(self,
                           app_order_id: str,
                           order_unique_identifier: str,
                           client_id: str = "",
                           is_pro: bool = False) -> Tuple[bool, List[Dict], str]:
        """Fetch order history"""
        
        route = f"orders?appOrderID={app_order_id}"
        
        if client_id:
            route += f"&clientID={client_id}"
        elif is_pro:
            route += "&clientID=*****"
        
        url = f"{self.base_url}{self.interactive_path}/{route}"
        
        try:
            response = self.session.get(url)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    result = data.get('result', [])
                    return True, result, json.dumps(data)
            
            return False, [], response.text
            
        except Exception as e:
            return False, [], str(e)
    
    def fetch_trades_history(self,
                            client_id: str = "",
                            is_pro: bool = False) -> Tuple[bool, List[Dict], str]:
        """Fetch trade history"""
        
        if client_id:
            route = f"{self.interactive_path}/orders/dealertradebook?clientID={client_id}"
        elif is_pro:
            route = f"{self.interactive_path}/orders/trades?clientID=*****"
        else:
            route = f"{self.interactive_path}/orders/trades"
        
        url = f"{self.base_url}{route}"
        
        try:
            response = self.session.get(url)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    result = data.get('result', [])
                    return True, result, json.dumps(data)
            
            return False, [], response.text
            
        except Exception as e:
            return False, [], str(e)