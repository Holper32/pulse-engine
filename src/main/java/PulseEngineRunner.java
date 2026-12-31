import model.Account;
import simulate.SimulationEngine;

import java.util.ArrayList;
import java.util.concurrent.ThreadLocalRandom;

public class PulseEngineRunner {
    private static long ID=0;
    static void main(String[] args) throws Exception {
        ArrayList arrayList=generateAccount(100);
        SimulationEngine simulationEngin = new SimulationEngine(arrayList);
        simulationEngin.runSimulation();
    }
    public static ArrayList<Account> generateAccount(int i){
        ArrayList<Account> accounts=new ArrayList<>();
        for (int j = 0; j < i; j++){
            Account account=new Account(ID++, ThreadLocalRandom.current().nextInt(0,100000));
            accounts.add(account);
        }
        return accounts;
    }
}