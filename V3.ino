#include <Arduino_FreeRTOS.h>
#include <queue.h>
#include <semphr.h> 

#define LED_PIN     13
#define BUZZER_PIN  11
#define ADC_PIN     A0

typedef struct {
  uint16_t adc;
  uint8_t  alarm;
} sensor_msg_t;

QueueHandle_t sensorQueue;
SemaphoreHandle_t xSerialMutex;

void SamplingTask(void *pvParameters)
{
  const TickType_t period = pdMS_TO_TICKS(100); 
  TickType_t lastWake = xTaskGetTickCount();

  float filtered = 0.0f;
  const float alpha = 0.2f;
  const float beta = 1.0f - alpha;
  const uint16_t THRESHOLD = 800;

  sensor_msg_t msg;

  filtered = analogRead(ADC_PIN); 

  for (;;)
  {
    uint16_t raw = analogRead(ADC_PIN);

    filtered = (alpha * raw) + (beta * filtered);
    
    msg.adc = (uint16_t)filtered;
    msg.alarm = (msg.adc > THRESHOLD);

    xQueueOverwrite(sensorQueue, &msg);

    vTaskDelayUntil(&lastWake, period);
  }
}

void AlarmOutputTask(void *pvParameters)
{
  pinMode(LED_PIN, OUTPUT);
  pinMode(BUZZER_PIN, OUTPUT);

  sensor_msg_t msg;
  uint8_t ledState = LOW;
  TickType_t delayTime;

  for (;;)
  {
    if (xQueuePeek(sensorQueue, &msg, 0) == pdPASS)
    {
      ledState = !ledState;
      digitalWrite(LED_PIN, ledState);
      
      if (msg.alarm) {
        digitalWrite(BUZZER_PIN, HIGH);
        delayTime = pdMS_TO_TICKS(100); 
      } else {
        digitalWrite(BUZZER_PIN, LOW);
        delayTime = pdMS_TO_TICKS(500); 
      }
    }
    else
    {
      digitalWrite(BUZZER_PIN, LOW);
      delayTime = pdMS_TO_TICKS(100); 
    }

    vTaskDelay(delayTime);
  }
}

void SerialTask(void *pvParameters)
{
  sensor_msg_t msg;
  uint8_t frame[6];

  for (;;)
  {
    if (xQueuePeek(sensorQueue, &msg, pdMS_TO_TICKS(100)) == pdPASS)
    {
      frame[0] = 0xAA;
      frame[1] = 0x55;
      frame[2] = (msg.adc >> 8) & 0xFF;
      frame[3] = msg.adc & 0xFF;
      frame[4] = msg.alarm ? 1 : 0; 
      frame[5] = frame[2] ^ frame[3] ^ frame[4];

      if (xSemaphoreTake(xSerialMutex, portMAX_DELAY) == pdTRUE) 
      {
        Serial.write(frame, 6);
        xSemaphoreGive(xSerialMutex);
      }
    }
    
    vTaskDelay(pdMS_TO_TICKS(200)); 
  }
}

void setup()
{
  Serial.begin(9600); 

  sensorQueue = xQueueCreate(1, sizeof(sensor_msg_t));

  xSerialMutex = xSemaphoreCreateMutex();

  if (sensorQueue != NULL) {

    xTaskCreate(SamplingTask, "ADC", 300, NULL, 3, NULL);
    xTaskCreate(AlarmOutputTask, "OUT", 128, NULL, 2, NULL);
    xTaskCreate(SerialTask, "SER", 256, NULL, 1, NULL);
    
    vTaskStartScheduler();
  } else {
    digitalWrite(LED_PIN, HIGH);
  }
}

void loop() {}