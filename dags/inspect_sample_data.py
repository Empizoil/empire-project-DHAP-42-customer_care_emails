import pandas as pd

df = pd.read_csv("dags/extraction/customer_care_emails.csv")
print(df.dtypes)
print(df.head(10))
print(df.isnull().sum())
print(df.shape)