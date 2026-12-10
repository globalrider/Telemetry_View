package demo;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;

@SpringBootApplication
@RestController
public class Application {
    record Event(
        String eventId,
        String patientId,
        int heartRate,
        int spo2,
        double temperature,
        int respiratoryRate,
        int bpSystolic,
        int bpDiastolic,
        boolean demoAlert,
        long timestamp,
        double inferenceMs
    ) {}
    record Point(
        long timestamp,
        int heartRate,
        int spo2,
        double temperature,
        int respiratoryRate,
        int bpSystolic,
        int bpDiastolic,
        boolean demoAlert,
        double inferenceMs
    ) {}
    private final ObjectMapper mapper;
    private final Map<String,Event> latest = new HashMap<>();
    private final Map<String,Deque<Integer>> windows = new HashMap<>();
    private final Map<String,Deque<Point>> histories = new HashMap<>();
    private final Set<String> seen = new LinkedHashSet<>();
    private long received = 0;
    public Application(ObjectMapper mapper) { this.mapper = mapper; }
    public static void main(String[] args) { SpringApplication.run(Application.class,args); }
    @KafkaListener(topics="patient-telemetry")
    public synchronized void consume(String message) throws Exception {
        Event e = mapper.readValue(message, Event.class);
        if (!seen.add(e.eventId())) return;
        if (seen.size()>10000) seen.remove(seen.iterator().next());
        received++;
        Event old = latest.get(e.patientId());
        if (old != null && old.timestamp()>e.timestamp()) return;
        latest.put(e.patientId(),e);
        Deque<Integer> q = windows.computeIfAbsent(e.patientId(),k->new ArrayDeque<>());
        q.addLast(e.heartRate()); if(q.size()>5) q.removeFirst();
        Deque<Point> h = histories.computeIfAbsent(e.patientId(),k->new ArrayDeque<>());
        h.addLast(new Point(
            e.timestamp(), e.heartRate(), e.spo2(), e.temperature(),
            e.respiratoryRate(), e.bpSystolic(), e.bpDiastolic(),
            e.demoAlert(), e.inferenceMs()
        ));
        if(h.size()>40) h.removeFirst();
    }
    @GetMapping("/api/status")
    public synchronized Map<String,Object> status() {
        var patients = new ArrayList<Map<String,Object>>();
        latest.values().stream().sorted(Comparator.comparing(Event::patientId)).forEach(e -> {
            Map<String,Object> p = new LinkedHashMap<>();
            p.put("patientId",e.patientId()); p.put("heartRate",e.heartRate());
            p.put("spo2",e.spo2()); p.put("temperature",e.temperature());
            p.put("respiratoryRate",e.respiratoryRate());
            p.put("bpSystolic",e.bpSystolic()); p.put("bpDiastolic",e.bpDiastolic());
            p.put("demoAlert",e.demoAlert()); p.put("timestamp",e.timestamp());
            p.put("stale",System.currentTimeMillis()-e.timestamp()>5000);
            p.put("average",windows.get(e.patientId()).stream().mapToInt(Integer::intValue).average().orElse(0));
            p.put("history", List.copyOf(histories.getOrDefault(e.patientId(), new ArrayDeque<>())));
            patients.add(p);
        });
        return Map.of("received",received,"patients",patients);
    }
}
