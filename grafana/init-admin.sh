#!/bin/bash

# Wait for Grafana to be ready
sleep 10

# Initialize admin user using API
curl -s -X POST http://localhost:3000/api/users \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Admin User",
    "email": "admin@grafana.local",
    "login": "admin",
    "password": "grafana_secure_password_456",
    "isAdmin": true
  }' || echo "Admin user may already exist"

# Change admin password if needed
curl -s -X PUT http://localhost:3000/api/users/1/password \
  -H "Content-Type: application/json" \
  -H "Authorization: Basic $(echo -n 'admin:admin' | base64)" \
  -d '{
    "password": "grafana_secure_password_456"
  }' || echo "Failed to set password with default credentials"
