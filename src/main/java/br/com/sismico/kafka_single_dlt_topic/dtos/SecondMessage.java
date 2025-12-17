package br.com.sismico.kafka_single_dlt_topic.dtos;

public class SecondMessage {
    private String id;
    private String telephone;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getTelephone() {
        return telephone;
    }

    public void setTelephone(String telephone) {
        this.telephone = telephone;
    }

    @Override
    public String toString() {
        return this.id + " - " + this.telephone;
    }
}
