Intelligent API Failure Prediction System
A production-ready, microservices-based platform designed to dynamically monitor API health, stream telemetry data in real-time, and leverage Machine Learning to predict and isolate network failures and server crashes.

🌟 The Problem It Solves
In modern microservice architectures, an application might depend on dozens of external APIs. When an external service begins silently failing, degrading in performance, or experiencing intermittent network spikes, standard downtime alerts often trigger too late.

This project solves that by:

Continuous Telemetry: Pinging APIs every few seconds to build a historical baseline of "normal" latency.
Proactive Anomaly Detection: Using an Isolation Forest Machine Learning model to detect when an API's response time statistically deviates from its normal operating curve before a complete outage occurs.
Dynamic Configuration: Allowing administrators to inject new targets to monitor on-the-fly without restarting the polling engine.
🏗️ Architecture & Tech Stack
This project is built using a modern, event-driven microservices architecture:

Spring Boot (Java): The powerful api-monitor service that routinely polls dynamic targets and acts as the robust data-collection engine.
Apache Kafka: The real-time message broker. Spring Boot produces telemetry event streams, and the ML backend consumes them instantly.
FastAPI & Scikit-Learn (Python): The ml-service backend that consumes the live Kafka stream, trains an Isolation Forest anomaly detection model, labels the data points, and exposes a REST API.
MongoDB: The NoSQL database used to store API configurations and long-term historical logs.
React.js & Chart.js: The dynamic frontend dashboard that visualizes real-time latency curves, plots ML-detected threat anomalies, and allows users to add new APIs through a seamless form.
Docker Compose: Container orchestration ensuring the entire ecosystem of 7 independent containers spins up reliably on any host.
🚀 Getting Started
Prerequisites
Docker Desktop installed and running on your machine.
Git (optional, for cloning).
1. Clone & Build
Open your terminal in the project root directory where the docker-compose.yml file is located.

bash
# Build the images and start all 7 containers in detached mode
docker-compose up -d --build
(Note: The initial build might take 5-10 minutes as it downloads Java/Python environments and compiles C-extensions for pandas and scikit-learn. Subsequent boots will be instant.)

2. Access the Dashboard
Once the terminal returns Started for all containers, open your web browser:

Main Dashboard: http://localhost
⚙️ Important Commands
Here are the essential Docker commands to manage the lifecycle of this project:

Start the entire system:

bash
docker-compose up -d
Stop the entire system gracefully:

bash
docker-compose stop
Completely tear down the system (Destroys containers but keeps Docker images):

bash
docker-compose down
View the logs of a specific service:

bash
# View the Java Poller logs
docker logs -f api-monitor
# View the Python ML logs
docker logs -f ml-service
Force fully rebuild a specific service after changing source code:

bash
docker-compose up -d --build --force-recreate <service_name>
# Example: docker-compose up -d --build --force-recreate dashboard
🎯 Usage & Functionality
View Default Targets: When the system boots, it immediately seeds 3 default tracking targets: GitHub API, JSONPlaceholder, and CoinDesk. You will immediately see them charting on the React dashboard.
Add Custom Target: Use the input form at the top of the dashboard.
Enter a URL (e.g., https://randomuser.me/api/)
Enter a short name (e.g., RandomUserAPI)
Click "Start Monitoring"
Dynamic Injection: The Spring Boot poller will immediately begin tracking your new target and publishing it to Kafka. The React Graph will automatically detect the new API, assign it a color, and begin plotting its live latency curve alongside the others.
Simulate a Failure: Add a deliberately broken API like https://httpstat.us/404 or a slow API like https://httpstat.us/200?sleep=5000. Watch the ML model isolate it and flag it in the red "Threat Anomalies" ticker natively!<img width="1919" height="930" alt="image" src="https://github.com/user-attachments/assets/56cd76b5-5f60-41df-b9f4-f4a3b80020e6" /><img width="593" height="723" alt="image" src="https://github.com/user-attachments/assets/66dd46b9-c1be-42d6-8efe-e97172a129c1" />
<img width="1225" height="776" alt="image" src="https://github.com/user-attachments/assets/479c78d0-f2f2-4f59-b5cf-406d902c58d5" />

