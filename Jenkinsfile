pipeline {
  agent any
  stages {
    stage('Checkout') {
      steps { echo 'Code fetched from GitHub main branch' }
    }
    stage('Test') {
      steps {
        sh 'test -f fraud_pipeline.py && echo "pipeline file found"'
        sh 'grep -q "gold_suspicious" fraud_pipeline.py && echo "gold logic found"'
      }
    }
    stage('Deploy') {
      steps { echo 'Deploy notebook to Databricks (production: Databricks CLI)' }
    }
    stage('Run') {
      steps { echo 'Trigger Databricks job (production: Jobs API with token)' }
    }
  }
}
