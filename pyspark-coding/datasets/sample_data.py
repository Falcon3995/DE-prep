from pyspark.sql import functions as F
from pyspark.sql.window import Window

def make(spark):
    tx=spark.createDataFrame([(1,"A","2026-01-01",50,"OK"),(2,"A","2026-01-02",200,"OK"),(3,"A","2026-01-02",200,"CANCELLED"),(4,"B","2026-01-01",25,"OK"),(5,"B","2026-01-03",100,"OK"),(6,"C","2026-01-03",None,"OK")],"id long, customer string, day string, amount long, status string").withColumn("day",F.to_date("day"))
    dim=spark.createDataFrame([("A","East"),("B","West"),("D","North")],"customer string, region string")
    nested=spark.createDataFrame([(1,["red","blue"],("Cleveland",),{"USD":10}),(2,[],("Akron",),{}),(3,None,None,None)],"id int, tags array<string>, address struct<city:string>, balances map<string,int>")
    raw=spark.createDataFrame([(1,'{"id":"e1","customer":{"id":"A"},"items":[{"sku":"x","qty":2},{"sku":"y","qty":1}]}'),(2,'{"id":"e2","customer":{"id":"B"},"items":[]}'),(3,'invalid')],"raw_id int,payload string")
    parsed=raw.withColumn("doc",F.from_json("payload","id string,customer struct<id:string>,items array<struct<sku:string,qty:int>>"))
    dirty=spark.createDataFrame([(1," Ravi ","10","001"),(2,"","bad","002"),(3,None,None,"003"),(4,"RAM","20","004")],"id int,name string,raw_amount string,account string")
    updates=spark.createDataFrame([("A",1,"old"),("A",2,"new"),("A",2,"new"),("A",3,"fix"),("B",1,"only")],"key string,seq int,value string")
    w=Window.partitionBy("customer").orderBy("day","id")
    return dict(spark=spark,F=F,Window=Window,tx=tx,dim=dim,nested=nested,raw=raw,parsed=parsed,dirty=dirty,updates=updates,w=w)
