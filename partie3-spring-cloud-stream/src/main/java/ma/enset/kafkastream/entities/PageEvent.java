package ma.enset.kafkastream.entities;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Date;

/** Evenement : un utilisateur a visite une page pendant une certaine duree (ms). */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PageEvent {
    private String name;
    private String user;
    private Date date;
    private long duration;
}
