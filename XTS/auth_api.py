# -*- coding: utf-8 -*-
"""
Created on Wed Feb  4 11:49:11 2026

@author: Administrator
"""

# auth_api.py
import requests
import json
from typing import Dict, Optional, Tuple
import base64
import pyotp
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class XTSAuthAPI:
    def __init__(self, base_url: str, api_key: str, secret_key: str, source: str):
        self.base_url = base_url
        self.api_key = api_key
        self.secret_key = secret_key
        self.source = source
        self.authorization_token = ""
        self.user_id = ""
        self.session = requests.Session()
        self.session.verify = False
        
    def host_lookup(self, password: str, version: str) -> Tuple[bool, str, str]:
        """Perform host lookup to get connection string"""
        try:
            payload = {
                "accesspassword": password,
                "version": version
            }
            
           
            response = self.session.post(
                self.base_url + "hostlookup/",
                json=payload,
                headers={'Content-Type': 'application/json', 'x-compression' : 'yes'}
            )
            
            print(f"\n=== RESPONSE DETAILS ===")
            print(f"Status Code: {response.status_code}")
          
            
            if response.status_code == 200:
                data = response.json()
                print(f"\n=== RESPONSE data ===")
                print(data)
                print(data.get('type'))
                if data.get('type'):
                    result = data['result']
                    unique_key = result.get('uniqueKey', '')
                    connection_string = result.get('connectionString', '')
                    self.base_url = connection_string
                    return True, unique_key, connection_string
            
            return False, "", response.text
            
        except Exception as e:
            return False, "", str(e)
    
    def create_session(self, interactive_path: str = "", 
                      unique_key: str = "",
                      qr_code: str = "") -> Tuple[bool, str]:
        """Create XTS session with or without TOTP"""
        
        if qr_code:
            return self._create_session_with_totp(interactive_path, unique_key, qr_code)
        else:
            return self._create_session_normal(interactive_path, unique_key)
    
    def _create_session_normal(self, interactive_path: str, unique_key: str) -> Tuple[bool, str]:
        """Create session without TOTP"""
        try:
            params = {
                "appKey": self.api_key,
                "secretKey": self.secret_key,
                "source": self.source
            }
            
            if interactive_path == "":
                params["uniqueKey"] = unique_key
            
            url = f"{self.base_url}{interactive_path}/user/session"
            
            print(url)
            response = self.session.post(
                url,
                json=params,
                headers={'Content-Type': 'application/json'}
            )
            
            print(f"\n=== RESPONSE DETAILS create_session_normal ===")
            print(f"Status Code: {response.status_code}")
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    result = data['result']
                    self.authorization_token = result.get('token', '')
                    self.user_id = result.get('userID', '')
                    return True, json.dumps(data)
            
            return False, response.text
            
        except Exception as e:
            return False, str(e)
    
    def _create_session_with_totp(self, interactive_path: str, 
                                 unique_key: str, 
                                 qr_code: str) -> Tuple[bool, str]:
        """Create session with TOTP authentication"""
        try:
            # Generate TOTP
            totp_key = base64.b32encode(qr_code.encode()).decode()
            totp = pyotp.TOTP(totp_key)
            two_factor_code = totp.now()
            
            # Validate TOTP
            totp_params = {
                "userID": self.user_id if hasattr(self, 'user_id') else "",
                "source": "WebAPI",
                "deviceType": "WEB",
                "pin": two_factor_code,
                "appKey": self.api_key
            }
            
            totp_url = f"{self.base_url}{interactive_path}/auth/verifytotp"
            response = self.session.post(totp_url, json=totp_params)
            
            if response.status_code != 200:
                return False, "TOTP validation failed"
            
            totp_data = response.json()
            if totp_data.get('type') != 'success':
                return False, "TOTP validation failed"
            
            access_token = totp_data['result'].get('accessToken', '')
            
            # Create session with access token
            session_params = {
                "secretKey": self.secret_key,
                "appKey": self.api_key,
                "accessToken": access_token
            }
            
            if interactive_path == "":
                session_params["uniqueKey"] = unique_key
            
            session_url = f"{self.base_url}{interactive_path}/user/session"
            response = self.session.post(session_url, json=session_params)
            
            if response.status_code == 200:
                data = response.json()
                if data.get('type') == 'success':
                    result = data['result']
                    self.authorization_token = result.get('token', '')
                    return True, json.dumps(data)
            
            return False, response.text
            
        except Exception as e:
            return False, str(e)
    
    def set_headers(self, headers: Dict[str, str]):
        """Set custom headers for the session"""
        self.session.headers.update(headers)
    
    def get_auth_token(self) -> str:
        """Get authorization token"""
        return self.authorization_token
    
    def get_user_id(self) -> str:
        """Get user ID"""
        return self.user_id
    
    def set_user_id(self, user_id: str):
        """Set user ID"""
        self.user_id = user_id