
# FAERS Dashboard

This dashboard was created using Streamlit to analyse adverse event reports from the FAERS database.

## Business questions

1. Which reactions are reported most often in women compared to men?
2. Do women report serious outcomes more often than men, by age group?

## Data

The data comes from the gold layer created in Project 2.

The following tables were used:
- gold.fact_adverse_event
- gold.dim_patient_profile
- gold.dim_reaction

The SQL queries are saved in the sql folder. Their results were exported from PostgreSQL using pgAdmin and saved as q4.csv and q5.csv in the data folder.

## Visualisations

The first chart shows the 20 most frequently reported reactions and compares their percentages in female and male reports.

The second chart shows the percentage of serious adverse event reports by sex and age group.

## Filters

The dashboard has a sex filter with two options: Female and Male.

The filter affects both charts:
- Selecting Female shows only female results.
- Selecting Male shows only male results.
- Selecting both shows the comparison between women and men.

## Running the dashboard

Install the required Python packages:

pip install streamlit pandas plotly

Run Streamlit from the repository root:

streamlit run dashboard/app.py

## Limitations

The FAERS data contains spontaneous adverse event reports. The percentages describe reporting patterns and cannot be interpreted as the risk of experiencing an adverse reaction.


## Validation 
For females aged 18–44, the dashboard showed 89 reports and a serious outcome percentage of 53.9%. These values matched the SQL query results. The sex filter was also tested, and both charts displayed only the selected sex.