import os
import requests
from dotenv import load_dotenv

class GenerationTokenAZAD():
    
    def __init__(self):
        load_dotenv()
        client_id = os.getenv("CLIENT_ID")
        client_secret = os.getenv("CLIENT_SECRET")
        tenant_id = os.getenv("TENANT_ID")
        url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
        
        self.__client_id = client_id
        self.__client_secret = client_secret
        self.__url = url
        
    def get_access_token(self):    
        data = {
            "client_id": self.__client_id,
            "client_secret": self.__client_secret,
            "scope": "https://graph.microsoft.com/.default",
            "grant_type": "client_credentials"
        }
        
        response = requests.post(self.__url, data=data)
        if response.status_code == 200:
            print(response.json())
            return response.json()["access_token"]
        else:
            print(f"Error: {response.status_code}")
            return None
        
if __name__ == "__main__":
    token = GenerationTokenAZAD()
    
    token.get_access_token()
        