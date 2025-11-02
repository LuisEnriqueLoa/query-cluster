from google.cloud import monitoring_v3
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
import os

class PodVolumeUtilization():
    
    def __init__ (self, time_min=1):
        load_dotenv()
        
        self.__project_id = os.getenv("GCP_PROJECT_ID") 
        self.__time_min = time_min
        
    @property
    def project_id(self):
        return self.__project_id
    
    @project_id.setter
    def project_id(self, project_id):
        self.__project_id = project_id
    
    @property
    def time_min(self):
        return self.__time_min
    
    @time_min.setter
    def time_min(self, time_min):
        self.__time_min = time_min
    
    def fetch_utilization(self):
        client = monitoring_v3.MetricServiceClient()
        project_name = f'projects/{self.project_id}'
        
        now= datetime.now(timezone.utc)
        interval_time = monitoring_v3.TimeInterval(
            end_time = now,
            start_time = now - timedelta(minutes=self.time_min)
        )
        
        metric_filter = (
            'metric.type = "kubernetes.io/pod/volume/utilization" '
            'AND resource.type = "k8s_pod" '
        )
        
        results_request = client.list_time_series(
            request={
                "name": project_name,
                "filter": metric_filter,
                "interval": interval_time,
                "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL
            }
        )
        
        return results_request
    
    def conversion_list(self):
        results_request = self.fetch_utilization()
        print(results_request)

    def raw_data(self):
        results_request = self.fetch_utilization()
        print('ya entro a la funcion raw_data')
        for series in results_request:
            print('----------------------------------------------------------')
            print(series)
            
if __name__ == '__main__':
    pod_utilization = PodVolumeUtilization(2)
    
    pod_utilization.conversion_list()
            
        
        
        
        
        
        