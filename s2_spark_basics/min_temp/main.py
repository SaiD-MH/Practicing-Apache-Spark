from pyspark import SparkConf, SparkContext
import collections

conf = SparkConf().setMaster("local").setAppName("MinTemp")
sc = SparkContext(conf = conf)

def lines_parsing(line):
    fields = line.split(',')
    stationID = fields[0]
    entryType = fields[2]
    temperature = float(fields[3]) * 0.1 * (9.0 / 5.0) + 32.0
    return (stationID, entryType, temperature)



lines = sc.textFile("./1800.csv")
parsed_lines = lines.map(lines_parsing)
filterd_lines = parsed_lines.filter(lambda x: 'TMAX' in x[1])

min_temps = filterd_lines.map(lambda x: (x[0], x[2]))

min_station = min_temps.reduceByKey(lambda x , y: max(x,y))
results = min_station.collect()
for res in results:
    print(f'Station id: {res[0]} , max temp: {res[1]}')









