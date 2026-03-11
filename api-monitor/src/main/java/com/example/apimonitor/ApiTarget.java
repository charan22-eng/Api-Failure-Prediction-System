package com.example.apimonitor;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "api_targets")
public class ApiTarget {

    @Id
    private String id;
    private String url;
    private String name;
    @org.springframework.data.mongodb.core.mapping.Field("isActive")
    private boolean isActive;

    public ApiTarget() {}

    public ApiTarget(String url, String name, boolean isActive) {
        this.url = url;
        this.name = name;
        this.isActive = isActive;
    }

    public String getId() { return id; }
    public void setId(String id) { this.id = id; }
    
    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public boolean isActive() { return isActive; }
    public void setActive(boolean active) { isActive = active; }
}
