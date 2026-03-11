package com.example.apimonitor;

public class ApiLog {
    private String api;
    private long response_time;
    private int status;
    private long timestamp;

    public ApiLog() {}

    public ApiLog(String api, long response_time, int status, long timestamp) {
        this.api = api;
        this.response_time = response_time;
        this.status = status;
        this.timestamp = timestamp;
    }

    public String getApi() {
        return api;
    }

    public void setApi(String api) {
        this.api = api;
    }

    public long getResponse_time() {
        return response_time;
    }

    public void setResponse_time(long response_time) {
        this.response_time = response_time;
    }

    public int getStatus() {
        return status;
    }

    public void setStatus(int status) {
        this.status = status;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }
}
