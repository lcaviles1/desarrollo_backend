package cl.duoc.banco.batch;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class BankBatchResilienceApplication {

	public static void main(String[] args) {
		ConfigurableApplicationContext context = SpringApplication.run(BankBatchResilienceApplication.class, args);
		System.exit(SpringApplication.exit(context));
	}

}
