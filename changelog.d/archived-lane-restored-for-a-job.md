changed
**A job sent to an archived lane gets the lane restored first.**
In v0.1.6 the job started the lane fresh and the archive stayed behind, unreachable by
plain name once the lane was archived again. The job now finds the lane as it was, and
no archive is left over.
