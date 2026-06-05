# 🌦️ Weather Data Hadoop-Style Pipeline

A Big Data pipeline built with **PySpark** that simulates a Hadoop-style batch processing workflow — ingesting raw weather data, cleaning it, running multi-step analysis, and generating visual reports across 5 major Indian cities.

---

## 📌 Project Overview

This project mimics how a real Hadoop MapReduce pipeline would process large-scale weather datasets — using Apache Spark as the distributed processing engine for high-performance batch analysis.

---

## 🛠️ Tech Stack

| Tool | Purpose |
|------|---------|
| Python 3.12 | Core language |
| Apache Spark (PySpark) | Distributed batch processing (Hadoop-style) |
| Pandas | Chart data preparation |
| Matplotlib | Data visualization |

---

## 📂 Project Structure

```
weather-data-hadoop-pipeline/
│
├── data/
│   └── weather_data.csv          # Raw weather records (5 cities, 6 months)
│
├── outputs/
│   ├── city_temperature.png      # Avg temperature per city
│   ├── monthly_temperature.png   # Monthly temperature trend
│   ├── city_rainfall.png         # Rainfall by city
│   └── weather_conditions.png    # Weather condition distribution
│
├── pipeline.py                   # Main PySpark pipeline script
├── requirements.txt              # Python dependencies
└── README.md
```

---

## ⚙️ Pipeline Steps

| Step | Description |
|------|-------------|
| Step 1 | **Data Ingestion** — Load CSV into Spark DataFrame |
| Step 2 | **Data Cleaning** — Remove nulls, filter invalid ranges |
| Step 3 | **City Analysis** — Avg/Max/Min temperature per city |
| Step 4 | **Monthly Trends** — Temperature trends over 6 months |
| Step 5 | **Rainfall Analysis** — Average rainfall by city |
| Step 6 | **Condition Distribution** — Frequency of weather types |
| Step 7 | **Heat Classification** — Categorize records by heat index |

---

## 📈 Sample Output Charts

### Average Temperature by City
![City Temperature](outputs/city_temperature.png)

### Monthly Temperature Trend
![Monthly Trend](outputs/monthly_temperature.png)

### Rainfall by City
![Rainfall](outputs/city_rainfall.png)

### Weather Condition Distribution
![Conditions](outputs/weather_conditions.png)

---

## 🚀 How to Run

**1. Clone the repository**
```bash
git clone https://github.com/KarthikeyaMogulluri/weather-data-hadoop-pipeline.git
cd weather-data-hadoop-pipeline
```

**2. Install dependencies**
```bash
pip install -r requirements.txt
```

**3. Run the pipeline**
```bash
python pipeline.py
```

---

## 🔍 Key Insights

- **Chennai** and **Delhi** record the highest temperatures in summer months
- **Mumbai** and **Bangalore** receive the most rainfall
- **Sunny** conditions dominate from February to April
- Temperature rises steadily from January, peaking in April–May

---

## 👤 Author

**Karthikeya Mogulluri**
- GitHub: [@KarthikeyaMogulluri](https://github.com/KarthikeyaMogulluri)
- LinkedIn: [karthikeya-](https://www.linkedin.com/in/karthikeya-/)
