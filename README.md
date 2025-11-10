# poc_incremental_load_weather_data_api
Implementing incremental aggregation process in pyspark notebook using global API data.
 
1.Fetch live weather data every 1hr using free OpenWeatherMap API(https://openweathermap.org/api)
2.Get data in JSON format from API and store raw data into table format.
3.Use the PySpark notebook to create hourly aggregates
	-Groups all data into 1-hour windows by city.
4.Apply aggregation on grouped data and save data into table.
5.Schedule this notebook every hour.
