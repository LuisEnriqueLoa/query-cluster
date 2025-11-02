from pod_utilization import PodVolumeUtilization
from filter_data_pod_utilization import FilterDataUtilization

pod_volume_utilization = PodVolumeUtilization(2)
list_time_series = pod_volume_utilization.fetch_utilization()

filter_data_utilization = FilterDataUtilization(list_time_series)
filter_data_utilization.to_dataframe()

