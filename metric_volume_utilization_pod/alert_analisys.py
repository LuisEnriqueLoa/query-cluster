import pandas as pd
from pod_utilization import PodVolumeUtilization
from filter_data_pod_utilization import FilterDataUtilization


class VolumeAlertAnalisys():
    
    def __init__(self, df):
        
        self.__df = df
        self.__alerts = []
        
    def utilization_analisys(self):
        self.__alerts.clear()

        for _, row in self.__df.iterrows():
            avg_volume = row["utilization"] * 10000000
            project_id = row["project_id"]
            cluster_name = row["cluster_name"]
            location = row["location"]
            namespace_name = row["namespace_name"]
            pod_name = row["pod_name"]
            volume_name = row["volume_name"]
            
            
            
            if avg_volume >= 98:
                prioridad = "Urgencia"
            elif avg_volume == 95:
                prioridad = "Alta"
            elif avg_volume == 90:
                prioridad = "Media"
            elif avg_volume == 80:
                prioridad = "Baja"
            else:
                continue
            
            self.__alerts.append({
                "prioridad": prioridad,
                "avg_volume": round(avg_volume, 2),
                "project_id": project_id,
                "cluster_name": cluster_name,
                "location": location,
                "namespace_name": namespace_name,
                "pod_name": pod_name,
                "volume_name": volume_name,
            })
            
    def __str__(self):
        list_alerts = []
        subject = 'WARNING: Alerta en Volumen de Pod'
        for alert in self.__alerts:
            alert_str = (
                f"\n'WARNING': Alerta con prioridad '{alert['prioridad']}' en Pod {alert['pod_name']} a {alert['avg_volume']}% de su capacidad de volumen.\n"
                f"* Volumen: {alert['volume_name']}\n"
                f"* Project: {alert['project_id']}\n"
                f"* Cluster: {alert['cluster_name']}\n"
                f"* Location: {alert['location']}\n"
                f"* Namespace: {alert['namespace_name']}\n"
            )
            list_alerts.append(alert_str)
        
        return "\n".join(list_alerts)
    
    def get_alert_summary(self):
        subject = 'WARNING: Alerta en Volumen de Pod'
        body = str(self) 
        return body, subject

        
if __name__ == "__main__":
    pod_volume_utilization = PodVolumeUtilization(2)
    list_time_series = pod_volume_utilization.fetch_utilization()

    filter_data_utilization = FilterDataUtilization(list_time_series)
    df = filter_data_utilization.to_dataframe()
    
    analisis = VolumeAlertAnalisys(df)
    analisis.utilization_analisys()
    
    body, subject = analisis.get_alert_summary()
    print(subject)
    print(body)