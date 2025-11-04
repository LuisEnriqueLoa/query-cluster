from pod_utilization import PodVolumeUtilization
from filter_data_pod_utilization import FilterDataUtilization
from alert_analisys import VolumeAlertAnalisys
from generation_token import GetTokenMicrosoftGraph
from send_alert import Email

pod_volume_utilization = PodVolumeUtilization(3)
list_time_series = pod_volume_utilization.fetch_utilization()

filter_data_utilization = FilterDataUtilization(list_time_series)
df = filter_data_utilization.to_dataframe()
    
analisis = VolumeAlertAnalisys(df)
analisis.utilization_analisys()
body, subject = analisis.get_alert_summary()

print(body)

get_token = GetTokenMicrosoftGraph()
token = get_token.get_access_token()
    
send_email = Email(token, subject, body)
send_email.send_email()
    

