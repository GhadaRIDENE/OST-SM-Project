import pandas as pd
from sktime.forecasting.naive import NaiveForecaster

# Historical authentication counts for one host (each observation represents 1 minute)
y_train=pd.Series([9, 11, 10, 8, 12, 10, 11, 9], dtype=float, name="event_count")
y_actual=55

model=NaiveForecaster(strategy="mean")
model.fit(y_train)

forecast=model.predict(fh=[1])
y_pred=float(forecast.iloc[0])

error=abs(y_actual-y_pred)

print(f"Predicted events: {y_pred:.1f}")
print(f"Actual events: {y_actual}")
print(f"Prediction error: {error:.1f}")
