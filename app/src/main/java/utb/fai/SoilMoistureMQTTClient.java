package utb.fai;

import org.eclipse.paho.client.mqttv3.MqttClient;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    private MqttClient client;
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;
    private volatile boolean irrigationRequested = false;
    private volatile long lastIrrigationRequestTime = 0;
    private volatile boolean running = false;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try {
            client = new MqttClient(Config.BROKER, Config.CLIENT_ID);
            client.connect();
            client.subscribe(Config.TOPIC_IN, (topic, message) -> {
                String payload = new String(message.getPayload());
                handleIncomingMessage(payload);
            });
            running = true;
            publishHumidity();
            Thread humidityThread = new Thread(() -> {
                while (running) {
                    try {
                        Thread.sleep(10000);
                        publishHumidity();
                    } catch (InterruptedException e) {
                        break;
                    }
                }
            });
            humidityThread.setDaemon(true);
            humidityThread.start();
            Thread irrigationThread = new Thread(() -> {
                while (running) {
                    try {
                        if (irrigationRequested) {
                            if (!irrigationSystem.isActive()) {
                                irrigationSystem.activate();
                                publishStatus(true);
                            }
                            if (irrigationSystem.hasFault()) {
                                publishFault("IRRIGATION_SYSTEM");
                                irrigationRequested = false;
                                irrigationSystem.deactivate();
                                publishStatus(false);
                            }
                            if (System.currentTimeMillis() - lastIrrigationRequestTime > 30000) {
                                irrigationRequested = false;
                                irrigationSystem.deactivate();
                                publishStatus(false);
                            }
                        }
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        break;
                    }
                }
            });
            irrigationThread.setDaemon(true);
            irrigationThread.start();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void handleIncomingMessage(String payload) {
        try {
            if (payload.equals(Config.REQUEST_GET_HUMIDITY)) {
                publishHumidity();
            } else if (payload.equals(Config.REQUEST_GET_STATUS)) {
                publishStatus(irrigationSystem.isActive());
            } else if (payload.equals(Config.REQUEST_START_IRRIGATION)) {
                irrigationRequested = true;
                lastIrrigationRequestTime = System.currentTimeMillis();
            } else if (payload.equals(Config.REQUEST_STOP_IRRIGATION)) {
                irrigationRequested = false;
                irrigationSystem.deactivate();
                publishStatus(false);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void publishHumidity() {
        try {
            if (humiditySensor.hasFault()) {
                publishFault("HUMIDITY_SENSOR");
                return;
            }
            float value = humiditySensor.readRAWValue();
            if (humiditySensor.hasFault()) {
                publishFault("HUMIDITY_SENSOR");
                return;
            }
            String msg = Config.RESPONSE_HUMIDITY + ";" + value;
            client.publish(Config.TOPIC_OUT, msg.getBytes(), 0, false);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void publishStatus(boolean active) {
        try {
            String status = active ? "irrigation_on" : "irrigation_off";
            String msg = Config.RESPONSE_STATUS + ";" + status;
            client.publish(Config.TOPIC_OUT, msg.getBytes(), 0, false);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void publishFault(String type) {
        try {
            String msg = Config.RESPONSE_FAULT + ";" + type;
            client.publish(Config.TOPIC_OUT, msg.getBytes(), 0, false);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
