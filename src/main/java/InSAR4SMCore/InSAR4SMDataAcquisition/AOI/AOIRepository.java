package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface AOIRepository extends JpaRepository<AOIEntity, Long> {

    Optional<AOIEntity> findByCode(String code);

    boolean existsByCode(String code);

    boolean existsByGridRowAndGridColumn(
            Integer gridRow,
            Integer gridColumn
    );
}