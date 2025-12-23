/* MQTT (over TCP) Example

   This example code is in the Public Domain (or CC0 licensed, at your option.)

   Unless required by applicable law or agreed to in writing, this
   software is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
   CONDITIONS OF ANY KIND, either express or implied.
*/

#include <stdio.h>
#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include "esp_wifi.h"
#include "esp_system.h"
#include "nvs_flash.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "protocol_examples_common.h"

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/queue.h"
#include "freertos/event_groups.h"
#include "lwip/sockets.h"
#include "lwip/dns.h"
#include "lwip/netdb.h"

#include "esp_log.h"
#include "mqtt_client.h"
#include <math.h>
#include "esp_system.h"
#include "unistd.h"
#include "nvs_flash.h"
#include "driver/uart.h"

#include "esp_log.h"
#include "sdkconfig.h"
#include "driver/gpio.h"
#include "crcTable.h"
static const char *TAG = "MQTT_EXAMPLE";
// Note: Some pins on target chip cannot be assigned for UART communication.
// Please refer to documentation for selected board and target to configure pins using Kconfig.
#define ECHO_TEST_TXD (CONFIG_ECHO_UART_TXD)
#define ECHO_TEST_RXD (CONFIG_ECHO_UART_RXD)

// RTS for RS485 Half-Duplex Mode manages DE/~RE
#define ECHO_TEST_RTS (CONFIG_ECHO_UART_RTS)

// CTS is not used in RS485 Half-Duplex Mode
#define ECHO_TEST_CTS (UART_PIN_NO_CHANGE)

#define BUF_SIZE (1024)
#define BAUD_RATE (19200)

// Read packet timeout
#define PACKET_READ_TICS (200 / portTICK_RATE_MS)
#define ECHO_TASK_STACK_SIZE (4095)
#define ECHO_TASK_PRIO (10)
#define ECHO_UART_PORT (CONFIG_ECHO_UART_PORT_NUM)

// Timeout threshold for UART = number of symbols (~10 tics) with unchanged state on receive pin
#define ECHO_READ_TOUT (3) // 3.5T * 8 = 28 ticks, TOUT=3 -> ~24..33 ticks

// Timeout threshold for UART = number of symbols (~10 tics) with unchanged state on receive pin
#define ECHO_READ_TOUT (3) // 3.5T * 8 = 28 ticks, TOUT=3 -> ~24..33 ticks

uint8_t req_ud2[8] = {0x27, 0x03, 0x00, 0x00, 0, 2};  // flow ;0x27 er slave address 39, last 2 for reading floatIEEE32bit
uint8_t display2[8] = {0x27, 0x03, 0x00, 0x06, 0, 2}; // temperature={1,3,0xA0,2};  //0x04 for read
uint8_t vol[8] = {0x27, 0x03, 0x00, 0x10, 0, 2};      // volume={1,3,0xA0,2};  //0x04 for read
// uint8_t vol2[8] = {0x27, 0x03, 0x00, 0x14, 0, 2}; //volume={1,3,0xA0,2};  //0x04 for read
uint8_t vol2[8] = {0x27, 0x04, 0x00, 0x34, 0, 2}; // volume={1,3,0xA0,2};  //0x04 for read  0x30
static esp_mqtt_client_handle_t client = NULL;
double Binary32ToDouble(int32_t value);
static void log_error_if_nonzero(const char *message, int error_code)
{
    if (error_code != 0)
    {
        ESP_LOGE(TAG, "Last error %s: 0x%x", message, error_code);
    }
}

/*
 * @brief Event handler registered to receive MQTT events
 *
 *  This function is called by the MQTT client event loop.
 *
 * @param handler_args user data registered to the event.
 * @param base Event base for the handler(always MQTT Base in this example).
 * @param event_id The id for the received event.
 * @param event_data The data for the event, esp_mqtt_event_handle_t.
 */

static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data)
{
    ESP_LOGD(TAG, "Event dispatched from event loop base=%s, event_id=%d", base, event_id);
    esp_mqtt_event_handle_t event = event_data;
    client = event->client;

    int msg_id;
    switch ((esp_mqtt_event_id_t)event_id)
    {
    case MQTT_EVENT_CONNECTED:
        ESP_LOGI(TAG, "MQTT_EVENT_CONNECTED");
        msg_id = esp_mqtt_client_subscribe(client, "channels/2298492/subscribe/fields/field1", 0);
        msg_id = esp_mqtt_client_subscribe(client, "channels/2298492/subscribe/fields/field2", 0);

        ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);

        msg_id = esp_mqtt_client_subscribe(client, "channels/2298492/subscribe/fields/field2", 0);
        ESP_LOGI(TAG, "sent subscribe successful, msg_id=%d", msg_id);

        msg_id = esp_mqtt_client_subscribe(client, "channels/2298492/subscribe/fields/field1", 0);
        ESP_LOGI(TAG, "sent subscribe successful, msg_id=%d", msg_id);

        break;
    case MQTT_EVENT_DISCONNECTED:
        ESP_LOGI(TAG, "MQTT_EVENT_DISCONNECTED");
        break;

    case MQTT_EVENT_SUBSCRIBED:

        break;
    case MQTT_EVENT_UNSUBSCRIBED:
        ESP_LOGI(TAG, "MQTT_EVENT_UNSUBSCRIBED, msg_id=%d", event->msg_id);
        break;
    case MQTT_EVENT_PUBLISHED:
        ESP_LOGI(TAG, "MQTT_EVENT_PUBLISHED, msg_id=%d", event->msg_id);
        break;
    case MQTT_EVENT_DATA:
        ESP_LOGI(TAG, "MQTT_EVENT_DATA");
        printf("TOPIC=%.*s\r\n", event->topic_len, event->topic);
        printf("DATA=%.*s\r\n", event->data_len, event->data);
        break;
    case MQTT_EVENT_ERROR:
        ESP_LOGI(TAG, "MQTT_EVENT_ERROR");
        if (event->error_handle->error_type == MQTT_ERROR_TYPE_TCP_TRANSPORT)
        {
            log_error_if_nonzero("reported from esp-tls", event->error_handle->esp_tls_last_esp_err);
            log_error_if_nonzero("reported from tls stack", event->error_handle->esp_tls_stack_err);
            log_error_if_nonzero("captured as transport's socket errno", event->error_handle->esp_transport_sock_errno);
            ESP_LOGI(TAG, "Last errno string (%s)", strerror(event->error_handle->esp_transport_sock_errno));
        }
        break;
    default:
        ESP_LOGI(TAG, "Other event id:%d", event->event_id);
        break;
    }
}

static void mqtt_app_start(void)
{
    esp_mqtt_client_config_t mqtt_cfg = {
        .uri = CONFIG_BROKER_URL,
        .port = 1883,
        // rockwool 4 m
        .client_id = "LAcdBy0uCCcdFQQvHQ85Bj0",
        .username = "LAcdBy0uCCcdFQQvHQ85Bj0",
        .password = ""};
#if CONFIG_BROKER_URL_FROM_STDIN
    char line[128];

    if (strcmp(mqtt_cfg.uri, "FROM_STDIN") == 0)
    {
        int count = 0;
        printf("Please enter url of mqtt broker\n");
        while (count < 128)
        {
            int c = fgetc(stdin);
            if (c == '\n')
            {
                line[count] = '\0';
                break;
            }
            else if (c > 0 && c < 127)
            {
                line[count] = c;
                ++count;
            }
            vTaskDelay(10 / portTICK_PERIOD_MS);
        }
        mqtt_cfg.uri = line;
        printf("Broker url: %s\n", line);
    }
    else
    {
        ESP_LOGE(TAG, "Configuration mismatch: wrong broker url");
        abort();
    }
#endif CONFIG_BROKER_URL_FROM_STDIN

    client = esp_mqtt_client_init(&mqtt_cfg);
    /* The last argument may be used to pass data to the event handler, in this example mqtt_event_handler */
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(client);
}
double Binary32ToDouble(int32_t value)
{
    int minus = -1, exponent;
    double fraction, result;

    if ((value & 0x80000000) == 0)
        minus = 1;
    exponent = ((value & 0x7F800000) >> 23) - 127;
    fraction = (value & 0x7FFFFF) + 0x800000;
    fraction = fraction / 0x800000;
    result = minus * fraction * pow(2, exponent);
    return (result);
}
static void echo_send(const int port, const uint8_t *str, uint8_t length)
{
    if (uart_write_bytes(port, str, length) != length)
    {
        ESP_LOGE(TAG, "Send data critical failure.");
        // add your code to handle sending failure here
        abort();
    }
    for (int i = 0; i < length; i++)
        ESP_LOGE(TAG, "%X\n", str[i]);
}

uint16_t modbusCRC(uint8_t *data, int length)
{
    uint16_t crc = 0xFFFF;
    for (int pos = 0; pos < length; pos++)
    {
        crc ^= (uint16_t)data[pos];
        for (int i = 0; i < 8; i++)
        {
            if (crc & 1)
            {                  // LSB is set
                crc >>= 1;     // Shift right
                crc ^= 0xA001; // XOR 0xA001
            }
            else
            { // LSB is not set
                crc >>= 1;
            };
        };
    };
    return crc;
}
// An example of echo test with hardware flow control on UART
static void echo_task(void *arg)
{
    const int uart_num = ECHO_UART_PORT;
    gpio_config_t io_conf = {};
    // char togle=0;
    int len = 0;

    uint32_t raw = 0;
    uint16_t CRC = 0;
    union
    {
        uint32_t b;
        float f;
    } u;

    uart_config_t uart_config = {
        .baud_rate = BAUD_RATE,
        .data_bits = UART_DATA_8_BITS,
        .parity = UART_PARITY_EVEN, // UART_PARITY_NO,   //UART_PARITY_EVEN,
        .stop_bits = UART_STOP_BITS_1,
        .flow_ctrl = UART_HW_FLOWCTRL_DISABLE, // UART_HW_FLOWCTRL_RTS,
        .rx_flow_ctrl_thresh = 12,             // 122,
        .source_clk = UART_SCLK_APB,
    };

    gpio_set_direction(CONFIG_ECHO_UART_RTS, GPIO_MODE_OUTPUT);
    gpio_set_level(CONFIG_ECHO_UART_RTS, 1);
    // Set UART log level
    esp_log_level_set(TAG, ESP_LOG_INFO);

    ESP_LOGI(TAG, "Start RS485 application test and configure UART.");

    // Install UART driver (we don't need an event queue here)
    // In this example we don't even use a buffer for sending data.
    ESP_ERROR_CHECK(uart_driver_install(uart_num, BUF_SIZE * 2, 0, 0, NULL, 0));

    // Configure UART parameters
    ESP_ERROR_CHECK(uart_param_config(uart_num, &uart_config));

    ESP_LOGI(TAG, "UART set pins, mode and install driver.");

    // Set UART pins as per KConfig settings
    ESP_ERROR_CHECK(uart_set_pin(uart_num, ECHO_TEST_TXD, ECHO_TEST_RXD, ECHO_TEST_RTS, ECHO_TEST_CTS));

    // Set RS485 half duplex mode
    ESP_ERROR_CHECK(uart_set_mode(uart_num, UART_MODE_RS485_HALF_DUPLEX));

    // Set read timeout of UART TOUT feature
    ESP_ERROR_CHECK(uart_set_rx_timeout(uart_num, ECHO_READ_TOUT));
    // CRC = CRC16(req_ud2, 6);
    CRC = modbusCRC(req_ud2, 6);
    req_ud2[6] = 0x00FF & CRC;
    req_ud2[7] = CRC >> 8;
    // display1[7] = CRC >> 8;
    uint16_t rec_CRC = 0;
    CRC = modbusCRC(display2, 6);
    CRC = modbusCRC(display2, 6);
    display2[6] = 0x00FF & CRC;
    display2[7] = CRC >> 8;
    CRC = modbusCRC(vol, 6);
    vol[6] = 0x00FF & CRC;
    vol[7] = CRC >> 8;
    CRC = modbusCRC(vol2, 6);
    vol2[6] = 0x00FF & CRC;
    vol2[7] = CRC >> 8;
    double res1 = 0, res2 = 0, res3 = 0, res4 = 0, new1 = 0, new2 = 0;
    int i = 0, n = 0, k = 0;
    // Allocate buffers for UART
    uint8_t *data = (uint8_t *)malloc(BUF_SIZE);
    uint8_t *data1 = (uint8_t *)malloc(BUF_SIZE);
    uint8_t *data2 = (uint8_t *)malloc(BUF_SIZE); // for volume
    uint8_t *data3 = (uint8_t *)malloc(BUF_SIZE); // for volume
    ESP_LOGI(TAG, "UART start recieve loop.\r\n");
    // echo_send(uart_num, "Start RS485 UART test.\r\n", 24);
    char payl[80] = {0};
    int msg_id = 0;

    while (1)
    {

        if (i < 5)
        {

            usleep(4000000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 1);
            // uart_write_bytes(uart_num,display1,6);
            echo_send(uart_num, req_ud2, 8); // flow
            // for(int i=0;i<6;i++)   ESP_LOGI(TAG,"trans :%X ",display1[i]);
            ESP_ERROR_CHECK(uart_wait_tx_done(uart_num, 400)); // 200
            usleep(8000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 0);
            usleep(8000);

            len = uart_read_bytes(uart_num, data, BUF_SIZE, PACKET_READ_TICS);
            ESP_LOGI(TAG, "legth 1 %d", len);
            if (len > 0)
            {
                ESP_LOG_BUFFER_HEXDUMP(TAG, data, len, ESP_LOG_INFO);
                for (int i = 0; i < len; i++)
                    ESP_LOGI(TAG, "data 1 hi\n %X", data[i]);
                rec_CRC = (data[data[2] + 4] << 8) + data[data[2] + 3];
                ESP_LOGI(TAG, "modtaget CRC \n %X", rec_CRC);
                CRC = modbusCRC(data, data[2] + 3);
                ESP_LOGI(TAG, "calculated CRC \n %X", CRC);
                raw = (data[3] << 24) + (data[4] << 16) + (data[5] << 8) + data[6];
                ESP_LOGI(TAG, "raw display1 %X\n", raw);

                u.b = raw;
                new1 = Binary32ToDouble(raw);
                printf("flow value %.4f\n", new1);
                if (rec_CRC == CRC)
                {

                    res1 = res1 + new1;

                    printf("flow l/h %g\n", res1);
                }
            }

            usleep(4000000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 1);
            //  uart_write_bytes(uart_num,display2,6);
            echo_send(uart_num, display2, 8);                  // tempeture
            ESP_ERROR_CHECK(uart_wait_tx_done(uart_num, 400)); // 200
            usleep(8000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 0);

            // ESP_ERROR_CHECK(uart_wait_tx_done(uart_num, 20));

            len = uart_read_bytes(uart_num, data1, BUF_SIZE, PACKET_READ_TICS);
            ESP_LOGI(TAG, "legth 2 %d", len);

            // Write data back to UART
            if (len > 0)
            {
                // gpio_set_level(CONFIG_ECHO_UART_RTS, 1);

                ESP_LOGI(TAG, "Received %u bytes:", len);
                ESP_LOG_BUFFER_HEXDUMP(TAG, data1, len, ESP_LOG_INFO);
                raw = (data1[3] << 24) + (data1[4] << 16) + (data1[5] << 8) + data1[6];
                ESP_LOGI(TAG, "raw display2 %X\n", raw);
                rec_CRC = (data1[data1[2] + 4] << 8) + data1[data1[2] + 3];
                ESP_LOGI(TAG, "modtaget CRC \n %X", rec_CRC);
                CRC = modbusCRC(data1, data1[2] + 3);
                ESP_LOGI(TAG, "calculated CRC \n %X", CRC);

                u.b = raw;
                new2 = Binary32ToDouble(raw);
                if (rec_CRC == CRC)
                {

                    res3 = res3 + new2;

                    printf("temperature %g oC\n ", res3);
                }
                for (int i = 1; i < len; i++)
                    ESP_LOGI(TAG, "%X", data1[i]);
            }
            usleep(4000000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 1);
            //  uart_write_bytes(uart_num,display2,6);
            echo_send(uart_num, vol2, 8);                      // volume
            ESP_ERROR_CHECK(uart_wait_tx_done(uart_num, 400)); // 200
            usleep(8000);
            gpio_set_level(CONFIG_ECHO_UART_RTS, 0);

            ESP_LOGI(TAG, "volume 2 request");

            // ESP_ERROR_CHECK(uart_wait_tx_done(uart_num, 20));

            len = uart_read_bytes(uart_num, data3, BUF_SIZE, PACKET_READ_TICS);
            ESP_LOGI(TAG, "legth 2 %d", len);

            // Write data back to UART
            if (len > 0)
            {
                // gpio_set_level(CONFIG_ECHO_UART_RTS, 1);

                ESP_LOGI(TAG, "Received %u bytes:", len);
                ESP_LOG_BUFFER_HEXDUMP(TAG, data3, len, ESP_LOG_INFO);
                raw = (data3[3] << 24) + (data3[4] << 16) + (data3[5] << 8) + data3[6];
                // raw=(data3[5] << 8) + data3[6];
                ESP_LOGI(TAG, "raw volume register %X\n", raw);
                rec_CRC = (data3[data3[2] + 4] << 8) + data3[data3[2] + 3];
                ESP_LOGI(TAG, "modtaget CRC \n %X", rec_CRC);
                CRC = modbusCRC(data3, data3[2] + 3);
                ESP_LOGI(TAG, "calculated CRC \n %X", CRC);

                u.b = raw;
                new2 = Binary32ToDouble(raw);
                // new2=raw;
                if (rec_CRC == CRC)
                {

                    res4 = res4 + new2;

                    //   printf("volume  %d\n", u.b);

                    printf("sum volume  %g\n", res4);
                }
                for (int i = 1; i < len; i++)
                    ESP_LOGI(TAG, "%X", data3[i]);
            }
            i++;
        }
        if (i == 5)
        {
            res1 = res1 / 5;
            printf("flow l/h  %g\n", res1);
            res3 = res3 / 5;
            printf("temperature  %g\n", res2);
            res4 = res4 / 5;
            printf("sum volume  %g\n", res4);
            if (res1 > 0.000001)
            {
                esp_mqtt_client_start(client);

                sprintf(payl, "field1=%f&field2=%f&field3=%f&status=MQTTPUBLISH", res1, res4, res3);
                // rockwool flowmeter 4m
                msg_id = esp_mqtt_client_publish(client, "channels/2298492/publish", payl, 0, 0, 0);

                ESP_LOGI(TAG, "sent publish successful, msg_id=%d", msg_id);
                esp_mqtt_client_stop(client);
            }

            k = 0;
            i = 0;
            n = 0;
            res1 = 0;
            res2 = 0;
            res3 = 0;
            res4 = 0;
        }

        vTaskDelay(pdMS_TO_TICKS(1000)); // 60 sekunder  6625
        //}
        // else i=0;
    }

    free(data);
    free(data1);
    free(data2);
    free(data3);
    vTaskDelete(NULL);
}

void app_main(void)
{
    ESP_LOGI(TAG, "[APP] Startup..");
    ESP_LOGI(TAG, "[APP] Free memory: %d bytes", esp_get_free_heap_size());
    ESP_LOGI(TAG, "[APP] IDF version: %s", esp_get_idf_version());

    esp_log_level_set("*", ESP_LOG_INFO);
    esp_log_level_set("MQTT_CLIENT", ESP_LOG_VERBOSE);
    esp_log_level_set("MQTT_EXAMPLE", ESP_LOG_VERBOSE);
    esp_log_level_set("TRANSPORT_BASE", ESP_LOG_VERBOSE);
    esp_log_level_set("esp-tls", ESP_LOG_VERBOSE);
    esp_log_level_set("TRANSPORT", ESP_LOG_VERBOSE);
    esp_log_level_set("OUTBOX", ESP_LOG_VERBOSE);

    ESP_ERROR_CHECK(nvs_flash_init());
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());

    /* This helper function configures Wi-Fi or Ethernet, as selected in menuconfig.
     * Read "Establishing Wi-Fi or Ethernet Connection" section in
     * examples/protocols/README.md for more information about this function.
     */
    ESP_ERROR_CHECK(example_connect());

    mqtt_app_start();
    xTaskCreate(echo_task, "uart_echo_task", ECHO_TASK_STACK_SIZE, NULL, ECHO_TASK_PRIO, NULL);
}
