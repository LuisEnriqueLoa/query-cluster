import requests
from dotenv import load_dotenv
import os
from generation_token import GetTokenMicrosoftGraph

class Email():
    
    def __init__(self, token, subject, body):
        load_dotenv()
        
        from_email = os.getenv("FROM_EMAIL")
        to_email = os.getenv("TO_EMAIL")
        
        url = f"https://graph.microsoft.com/v1.0/users/{from_email}/sendMail"
        
        #self.__from_email = from_email
        self.__to_email = to_email
        self.__token = token
        self.__body = body
        self.__subject = subject
        self.__url = url

    def send_email(self):
        headers = {
            "Authorization": f"Bearer {self.__token}",
            "Content-Type": "application/json"
        }
        email_msg = {
            "message": {
                "subject": self.__subject,
                "body": {
                    "content": self.__body
                },
                "toRecipients": [
                    {"emailAddress": {"address": self.__to_email}}
                ]
            }
        }
        
        response = requests.post(self.__url, headers=headers, json=email_msg)
        print("Status:", response.status_code)
        print("Response:", response.text)

        
            
if __name__ == '__main__':
    get_token = GetTokenMicrosoftGraph()
    token = get_token.get_access_token()
    
    subject = 'Mesaje de Prueba'
    body = 'Este es un correo de prueba desde Python. \n\nSaludos.'
    
    send_email = Email(token, subject, body)
    send_email.send_email()
            
            
        
        
        
        
        
