package analytics;

import model.Report;
import service.ShutdownUtils;

import java.util.Objects;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.TimeUnit;

public class ReportAggregator implements AutoCloseable {
    private static final int THRESHOLD = 10_000;
    private final ForkJoinPool forkJoinPool=new ForkJoinPool();
    public Report aggregate(Report[] array) {
        Objects.requireNonNull(array, "Массив отчётов не может быть null");
        if (array.length == 0) {
            return Report.EMPTY;
        }
        return forkJoinPool.invoke(new AggregateTask(array, 0, array.length));
    }

    private static final class AggregateTask extends RecursiveTask<Report> {
        private final Report[] array;
        private final int start;
        private final int end;

        private AggregateTask(Report[] array, int start, int end) {
            this.array = array;
            this.start = start;
            this.end = end;
        }

        @Override
        protected Report compute() {
            int length=end-start;
            if (length<=THRESHOLD){
                Report res=Report.EMPTY;
                for (int i = start; i <end ; i++) {
                    res=res.merge(array[i]);
                }
                return res;
            }
            int mid=start+(end-start)/2;
            AggregateTask left=new AggregateTask(array,start, mid);
            AggregateTask right=new AggregateTask(array,mid,end);
            left.fork();
            Report rightRes=right.compute();
            Report leftRes=left.join();
            return  rightRes.merge(leftRes);
        }
    }

    @Override
    public void close(){
        forkJoinPool.close();
    }
    public void shutdown(long timeout, TimeUnit unit) {
        ShutdownUtils.shutdownGracefully(forkJoinPool, timeout, unit);
    }
}
