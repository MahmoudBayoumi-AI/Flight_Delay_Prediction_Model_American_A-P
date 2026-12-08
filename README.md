# Flight Delay Prediction
A two-stage predictive machine learning engine that forecasts the on-time performance of flights for 15 different airports in the USA based on data collected between 2016 and 2017.

> Original project: this repository is a copy of nive927/Flight_Delay_Prediction by Nivedhitha D, which is where the notebooks, the report PDF and this README come from. The results below are from her run, not mine.

![](Report/Flight_Delay_Prediction_Pipelining_Flowchart.png)
- Check out the two-stage machine learning model [here!](./12_Pipelined_Model.ipynb)
- Check out the details of the project in this [Report!](./Report/Two_Stage_Flight_Delay_Prediction_Report_Nivedhitha_D.pdf)

## Abstract
Flights are said to be delayed when they arrive later than the scheduled arrival time. This delay is predominantly influenced by environmental conditions. Flight delay is vexatious for passengers and also incurs an agonizingly high financial loss to airlines and countries. A structured prediction system is an indispensable tool to help aviation authorities effectively alleviate flight delays. This project aims to build a two-stage machine learning engine to effectively predict the arrival delay of a flight in minutes after departure based on real-time
flight and weather data. A classifier first predicts if the flight will be delayed or not, and subsequently a regression model predicts the arrival delay in minutes if the flight is expected to be delayed.

## Code Walkthrough
1. [Data directory setup](./01_Data_Directory_Setup.ipynb)
2. [Flight data pre-processing](./02_Flight_Data_Processing.ipynb)
3. [Weather data pre-processing](./03_Weather_Data_Processing.ipynb)
4. [Merging the flight and weather data](./04_Merging_Flight_and_Weather_Data.ipynb)
5. [Classifying flights as delayed or on-time](./05_Classification.ipynb)
6. [Study of ways to handle class imbalance in the data set](./06_Handling_Imbalance.ipynb)
7. [Random Under-sampling](./07_Random_Under_Sampling.ipynb)
8. [Random Over-sampling](./08_Random_Over_Sampling.ipynb)
9. [Synthetic Minority Over-sampling TEchnique (SMOTE)](./09_SMOTE.ipynb)
10. [Comparison of the different sampling techniques to handle imbalance](./10_Classification_Inference.ipynb)
11. [Regression model to predict the arrival delay in minutes](./11_Regression.ipynb)
12. [Final implementation of the two-stage machine learning model to predict flight delay](./12_Pipelined_Model.ipynb)

## What I changed from the original
- Notebooks 02, 03, 04, 05, 06, 07, 08, 09 and 11 were reworked and re-run on my own data. The original cells are kept in each notebook, commented out, so the two versions can be compared side by side.
- Weather data: instead of pre-downloaded per-airport JSON files, I pull hourly observations from the IEM (Iowa Environmental Mesonet) archive and Meteostat, map each IATA airport to its weather station, and build the feature table from them.
- Flight data: downloaded from the BTS On-Time Performance archive with the script in data-wrangling/, then loaded as one combined CSV instead of the per-month files, with departure and arrival times converted to a single HH:MM key so they can be merged with the hourly weather.
- Notebooks 01, 10 and 12 are unchanged from the original, including the outputs stored in them.
- Added main.py, a FastAPI service that returns a predicted arrival delay in minutes from a flight's in-flight features (/predict, /airports, /health). It loads the trained model from lastmodel/, which is not in this repository yet, so it will not start until those files are added.

## Result
These are the original author's results, kept from notebook 12 as she published it. The flight and weather data were combined into a single data set and pre-processed to train a two-stage machine learning model that predicts flight arrival delay. Due to class imbalance, there was an inherent bias towards the majority class, ’Not Delayed’ flights (class 0). The data was sampled using SMOTE before classification to overcome the bias. Out of five different algorithms, the Random Forest classifier gave the best F1 score (0.78) and Recall (0.74) for the delayed flights. Subsequently, the Random Forest regressor was pipe-lined, giving MAE 7.178 minutes and RMSE 11.283 minutes with an R2 score of 0.977. In conclusion, the flight delay prediction was efficient, and the Machine Learning model exhibited good performance.

## Results of my re-run

Notebook 11, on the data I rebuilt. Test-set metrics for the arrival-delay regression, one row per regressor:

| Regressor | RMSE | MAE | R2 |
| --- | --- | --- | --- |
| LinearRegression | 17.332083 | 11.737599 | 0.958269 |
| DecisionTreeRegressor | 24.310961 | 16.232678 | 0.917897 |
| GradientBoostingRegressor | 16.945249 | 11.476553 | 0.960111 |
| RandomForestRegressor | 16.828067 | 11.599848 | 0.960661 |
| ExtraTreesRegressor | 17.052848 | 11.717880 | 0.959603 |

These come from a different dataset than the original author's, so they are not comparable with the figures in the Result section above.

# Installation Requirements
## Environment
It is recommended to have a Linux or macOS development environment for convenience, although the code runs on Windows 10. <br>
Use Anaconda to manage your packages and Python 3 (version >= 3.8.0 recommended). <br>
Running the code on <strong>Jupyter Notebook</strong> is also recommended.

## Dependencies
### With Anaconda, no need to install
- matplotlib
- scikit-learn
- numpy
- pandas
### Others
Remember to use conda, not pip for installing these
- missingno
- imblearn
### Latex for documentation - Ubuntu
- texlive-full

## Data
The raw data is not in this repository. The flight data is public BTS On-Time Performance data and the weather data comes from IEM and Meteostat; both are pulled by the code in data-wrangling/ and 03_Weather_Data_Processing.ipynb. My intermediate files are in the Google Drive folder linked in data-wrangling/data/flight_data/Data Source link.
