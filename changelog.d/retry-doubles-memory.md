fixed
**A job killed for exceeding its memory cap is retried with double the cap.**
The retry gets up to the cap of the host it ran on. Before, the retry got the same cap
and died the same way. At that ceiling the job is not retried. It ends with the peak it
reached and a hint to resubmit with more memory.
